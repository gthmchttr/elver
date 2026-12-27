//! From an address and what `storage` says about it to clients of the library.

use crate::credentials::{Fetch, Proof, Renewed, Role, Tool};
use crate::runtime::wait;
use async_trait::async_trait;
use elver_sdk::protocol::storage::{Address, Cloud};
use elver_sdk::{Cancel, Error};
use object_store::aws::{AmazonS3, AmazonS3Builder, AwsCredential, AwsCredentialProvider};
use object_store::azure::{split_sas, MicrosoftAzure, MicrosoftAzureBuilder};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::gcp::{GoogleCloudStorage, GoogleCloudStorageBuilder};
use object_store::{ClientOptions, RetryConfig, StaticCredentialProvider};
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// How to look something up in the environment.
pub(crate) type Env<'a> = &'a (dyn Fn(&str) -> Option<String> + Sync);

/// One bucket, reached in two ways: for small answers, where silence means that something is
/// broken, and for sending a part, during which a store is silent however long that takes.
#[derive(Clone)]
pub(crate) enum Client {
    S3(Two<AmazonS3>),
    Gcs(Two<GoogleCloudStorage>),
    Azure(Two<MicrosoftAzure>),
}

#[derive(Clone)]
pub(crate) struct Two<T> {
    pub quick: Arc<T>,
    pub patient: Arc<T>,
}

impl<T> Two<T> {
    fn build(
        build: impl Fn(ClientOptions) -> object_store::Result<T>,
        http: bool,
    ) -> elver_sdk::Result<Self> {
        let options = ClientOptions::new()
            .with_user_agent(http::HeaderValue::from_static(concat!(
                "elver/",
                env!("CARGO_PKG_VERSION")
            )))
            .with_allow_http(http)
            .with_connect_timeout(Duration::from_secs(5));
        let quick =
            options.clone().with_timeout_disabled().with_read_timeout(Duration::from_secs(30));
        // 16 MiB at 45 KB a second.
        let patient = options.with_timeout(Duration::from_secs(360));
        let build = |options| {
            build(options).map(Arc::new).map_err(|_| {
                Error::config("the settings under `storage` or in the environment cannot be used")
            })
        };
        Ok(Self { quick: build(quick)?, patient: build(patient)? })
    }
}

/// Sends a space in what follows `?` as `%20`. The library sends `+`, which is as right, but RustFS
/// then finds the signature wrong.
#[derive(Debug)]
struct Spaces<T>(T);

impl HttpConnector for Spaces<ReqwestConnector> {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Spaces(self.0.connect(options)?)))
    }
}

#[async_trait]
impl HttpService for Spaces<HttpClient> {
    async fn call(&self, mut request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let text = request.uri().to_string();
        if let Some((path, query)) = text.split_once('?').filter(|(_, query)| query.contains('+')) {
            if let Ok(uri) = format!("{path}?{}", query.replace('+', "%20")).parse() {
                *request.uri_mut() = uri;
            }
        }
        self.0.execute(request).await
    }
}

pub(crate) struct Connected {
    pub client: Client,
    /// Where the credentials come from.
    pub login: String,
}

/// Trying again is done by us, because the library neither hears a cancel nor sends fewer
/// requests, and does not say if an earlier try may have worked.
fn once() -> RetryConfig {
    RetryConfig { max_retries: 0, ..RetryConfig::default() }
}

/// Libraries for connections take the cryptography that the process has chosen. If another part of
/// it chose first, that is fine.
///
/// It is `ring`, which makes a connector 2 MB smaller than `aws-lc-rs`. What it lacks, and why
/// `rustls` calls it deprecated, is an exchange of keys that quantum computers cannot break.
#[allow(deprecated)]
pub(crate) fn tls() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub(crate) fn connect(
    store: &Address,
    settings: &Value,
    env: Env<'_>,
    cancel: &Cancel,
) -> elver_sdk::Result<Connected> {
    tls();
    let set = |name: &str| settings.get(name).and_then(Value::as_str).map(String::from);
    let from = |names: &[&str]| {
        names.iter().find_map(|n| env(n).filter(|v| !v.is_empty()).map(|v| (n.to_string(), v)))
    };
    let http =
        |endpoint: &Option<String>| endpoint.as_ref().is_some_and(|e| e.starts_with("http://"));
    match store.cloud {
        Cloud::S3 => s3(store, &set, &from, http, cancel),
        Cloud::Gcs => {
            let endpoint = set("endpoint");
            let mut builder =
                GoogleCloudStorageBuilder::new().with_bucket_name(&store.bucket).with_retry(once());
            if let Some(endpoint) = &endpoint {
                builder = builder.with_base_url(endpoint);
            }
            let named = set("credentials").map(|path| ("`storage`".to_owned(), path));
            let named = named.or_else(|| {
                let (name, path) = from(&["GOOGLE_APPLICATION_CREDENTIALS"])?;
                Some((format!("the environment ({name})"), path))
            });
            let login = match named {
                Some((place, path)) => {
                    google_file(&path, &place)?;
                    builder = builder.with_application_credentials(path);
                    place
                }
                None => {
                    let gcloud = from(&["HOME"]).map(|(_, home)| {
                        Path::new(&home).join(".config/gcloud/application_default_credentials.json")
                    });
                    match gcloud.filter(|f| f.is_file()) {
                        Some(file) => {
                            google_file(&file.to_string_lossy(), "the login of `gcloud`")?;
                            "the login of `gcloud`".into()
                        }
                        None => "this machine, as neither `storage` nor the environment \
                                 (GOOGLE_APPLICATION_CREDENTIALS) nor `gcloud` has any"
                            .into(),
                    }
                }
            };
            let build = |o| builder.clone().with_client_options(o).build();
            Ok(Connected { client: Client::Gcs(Two::build(build, http(&endpoint))?), login })
        }
        Cloud::Azure => azure(store, &set, &from, http),
        Cloud::Web => Err(Error::fatal("a web address is not a store")),
    }
}

/// Says what is wrong with a file of credentials, in words of ours.
fn google_file(path: &str, place: &str) -> elver_sdk::Result<()> {
    let refuse =
        |why: &str| Err(Error::config(format!("the Google credentials from {place} {why}")));
    if path.trim_start().starts_with('{') {
        return refuse("must be the path of a file, not its content");
    }
    let Ok(text) = std::fs::read(path) else {
        return refuse("name a file that cannot be read");
    };
    let Ok(file) = serde_json::from_slice::<Value>(&text) else {
        return refuse("are not a file with credentials, which would be JSON");
    };
    match file["type"].as_str() {
        Some("service_account" | "authorized_user") => Ok(()),
        Some("external_account") => {
            refuse("are for a federated identity, which Elver does not support yet")
        }
        _ => refuse("are of a kind that Elver does not know"),
    }
}

/// A setting under `storage`.
type Set<'a> = &'a dyn Fn(&str) -> Option<String>;
/// The first of these variables that is set, with its name.
type First<'a> = &'a dyn Fn(&[&str]) -> Option<(String, String)>;

fn s3(
    store: &Address,
    set: Set<'_>,
    from: First<'_>,
    http: impl Fn(&Option<String>) -> bool,
    cancel: &Cancel,
) -> elver_sdk::Result<Connected> {
    let env = |names: &[&str]| from(names).map(|(_, value)| value);
    let endpoint = set("endpoint").or_else(|| env(&["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"]));
    let region = match (set("region"), &endpoint) {
        (Some(region), _) => Some(region),
        // The bucket knows it best.
        (None, None) => region_of(&store.bucket, cancel)?,
        (None, Some(_)) => None,
    };
    let region = region
        .or_else(|| env(&["AWS_REGION", "AWS_DEFAULT_REGION"]))
        .unwrap_or_else(|| "us-east-1".into());
    let mut builder = AmazonS3Builder::new()
        .with_bucket_name(&store.bucket)
        .with_region(&region)
        // Some servers only know the old way to delete.
        .with_disable_bulk_delete(true)
        .with_http_connector(Spaces(ReqwestConnector::default()))
        .with_retry(once());
    if let Some(endpoint) = &endpoint {
        builder = builder.with_endpoint(endpoint);
    }

    let keys = |id, secret, token| -> AwsCredentialProvider {
        let credential = AwsCredential { key_id: id, secret_key: secret, token };
        Arc::new(StaticCredentialProvider::new(credential))
    };
    let path = env(&["PATH"]).unwrap_or_default();
    let program = std::env::split_paths(&path).map(|dir| dir.join("aws")).find(|f| f.is_file());
    let tool = |profile| renewed(Tool::new(program.clone(), profile));
    let take_on = |role, with| {
        let region = region.clone();
        let endpoint = env(&["AWS_ENDPOINT_URL_STS"])
            .unwrap_or_else(|| format!("https://sts.{region}.amazonaws.com"));
        let options = ClientOptions::new().with_allow_http(endpoint.starts_with("http://"));
        let client = ReqwestConnector::default().connect(&options);
        let client =
            client.map_err(|_| Error::config("cannot prepare a connection to take on a role"))?;
        Ok::<_, Error>(Role { role, with, endpoint, region, client })
    };
    let from_env = env(&["AWS_ACCESS_KEY_ID"]).zip(env(&["AWS_SECRET_ACCESS_KEY"]));
    // Environments that have these belong to a container, which has no other identity.
    let web = env(&["AWS_WEB_IDENTITY_TOKEN_FILE"]).zip(env(&["AWS_ROLE_ARN"]));
    let relative = env(&["AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"]);
    let full = env(&["AWS_CONTAINER_CREDENTIALS_FULL_URI"])
        .zip(env(&["AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"]));
    let configured = || {
        let home = env(&["HOME"]).unwrap_or_default();
        let files = ["credentials", "config"].map(|f| Path::new(&home).join(".aws").join(f));
        program.is_some() && files.iter().any(|f| f.is_file())
    };
    let (provider, mut login) = if let Some(id) = set("access_key_id") {
        let secret = set("secret_access_key").unwrap_or_default();
        (Some(keys(id, secret, set("session_token"))), "`storage`".to_owned())
    } else if let Some(profile) = set("profile") {
        let login = format!("the profile {profile:?} in `storage`");
        (Some(tool(Some(profile))), login)
    } else if let Some((id, secret)) = from_env {
        let login = "the environment (AWS_ACCESS_KEY_ID)".into();
        (Some(keys(id, secret, env(&["AWS_SESSION_TOKEN"]))), login)
    } else if let Some(profile) = env(&["AWS_PROFILE"]) {
        (Some(tool(Some(profile))), "the environment (AWS_PROFILE)".into())
    } else if let Some((file, role)) = web {
        let login = "the environment (AWS_WEB_IDENTITY_TOKEN_FILE)".into();
        (Some(renewed(take_on(role, Proof::File(file))?)), login)
    } else if let Some(uri) = relative {
        use object_store::aws::AmazonS3ConfigKey as Key;
        builder = builder.with_config(Key::ContainerCredentialsRelativeUri, uri);
        (None, "this container".into())
    } else if let Some((uri, file)) = full {
        use object_store::aws::AmazonS3ConfigKey as Key;
        builder = builder
            .with_config(Key::ContainerCredentialsFullUri, uri)
            .with_config(Key::ContainerAuthorizationTokenFile, file);
        (None, "this container".into())
    } else if configured() {
        (Some(tool(None)), "the default profile of the AWS command line tool".into())
    } else {
        if let Some(address) = env(&["AWS_EC2_METADATA_SERVICE_ENDPOINT"]) {
            builder = builder.with_metadata_endpoint(address);
        }
        let nothing = "this machine, as neither `storage` nor the environment \
                       (AWS_ACCESS_KEY_ID, AWS_PROFILE) has any";
        (None, nothing.into())
    };
    if let Some(provider) = provider {
        builder = builder.with_credentials(provider);
    }
    if let Some(role) = set("role") {
        let with = Two::build(|o| builder.clone().with_client_options(o).build(), true)?;
        let with = Proof::Keys(with.quick.credentials().clone());
        builder = builder.with_credentials(renewed(take_on(role, with)?));
        login = format!("the role in `storage`, taken on with those from {login}");
    }
    let build = |o| builder.clone().with_client_options(o).build();
    Ok(Connected { client: Client::S3(Two::build(build, http(&endpoint))?), login })
}

fn renewed(from: impl Fetch) -> AwsCredentialProvider {
    Arc::new(Renewed::new(from))
}

/// Any bucket says where it is, also to those who may not read it.
fn region_of(bucket: &str, cancel: &Cancel) -> elver_sdk::Result<Option<String>> {
    let bucket = bucket.to_owned();
    let options = ClientOptions::new().with_timeout(Duration::from_secs(5));
    let asked = wait(cancel, async move {
        object_store::aws::resolve_bucket_region(&bucket, &options).await.ok()
    });
    cancel.check()?;
    Ok(asked.flatten())
}

fn azure(
    store: &Address,
    set: Set<'_>,
    from: First<'_>,
    http: impl Fn(&Option<String>) -> bool,
) -> elver_sdk::Result<Connected> {
    let env = |names: &[&str]| from(names).map(|(_, value)| value);
    let account = store.account.clone().or_else(|| set("account"));
    let Some(account) = account.or_else(|| env(&["AZURE_STORAGE_ACCOUNT_NAME"])) else {
        return Err(Error::config(format!(
            "which storage account is {store} in? Set `account` for it under `storage`, or \
             AZURE_STORAGE_ACCOUNT_NAME"
        )));
    };
    let endpoint = set("endpoint");
    let mut builder = MicrosoftAzureBuilder::new()
        .with_account(account)
        .with_container_name(&store.bucket)
        .with_retry(once());
    if let Some(endpoint) = &endpoint {
        builder = builder.with_endpoint(endpoint.clone());
    }
    let sas = |builder: MicrosoftAzureBuilder, token: &str, place: &str| {
        let pairs = split_sas(token).map_err(|_| {
            Error::config(format!(
                "the `sas_token` from {place} is not one: it is like sv=...&sig=..."
            ))
        })?;
        Ok::<_, Error>(builder.with_sas_authorization(pairs))
    };
    let application = |builder: MicrosoftAzureBuilder, get: &dyn Fn(&str) -> Option<String>| {
        let mut builder = builder;
        if let Some(id) = get("client_id") {
            builder = builder.with_client_id(id);
        }
        if let Some(id) = get("tenant_id") {
            builder = builder.with_tenant_id(id);
        }
        if let Some(secret) = get("client_secret") {
            builder = builder.with_client_secret(secret);
        }
        if let Some(file) = env(&["AZURE_FEDERATED_TOKEN_FILE"]) {
            builder = builder.with_federated_token_file(file);
        }
        if let Some(host) = env(&["AZURE_AUTHORITY_HOST"]) {
            builder = builder.with_authority_host(host);
        }
        match env(&["IDENTITY_ENDPOINT"]) {
            Some(endpoint) => builder.with_msi_endpoint(endpoint),
            None => builder,
        }
    };
    let key = ["AZURE_STORAGE_ACCOUNT_KEY", "AZURE_STORAGE_ACCESS_KEY"];
    let own = |name: &str| {
        let upper = name.to_uppercase();
        env(&[&format!("AZURE_{upper}"), &format!("AZURE_STORAGE_{upper}")])
    };
    let login = if let Some(key) = set("account_key") {
        builder = builder.with_access_key(key);
        "`storage`".to_owned()
    } else if let Some(token) = set("sas_token") {
        builder = sas(builder, &token, "`storage`")?;
        "`storage`".into()
    } else if set("client_id").is_some() {
        builder = application(builder, set);
        "`storage`".into()
    } else if let Some((name, key)) = from(&key) {
        builder = builder.with_access_key(key);
        format!("the environment ({name})")
    } else if let Some((name, token)) = from(&["AZURE_STORAGE_SAS_TOKEN", "AZURE_STORAGE_SAS_KEY"])
    {
        builder = sas(builder, &token, "the environment")?;
        format!("the environment ({name})")
    } else if own("client_id").is_some() {
        builder = application(builder, &own);
        "the environment (AZURE_CLIENT_ID)".into()
    } else {
        let signed_in = env(&["HOME"]).is_some_and(|home| Path::new(&home).join(".azure").is_dir());
        if signed_in && env(&["IDENTITY_ENDPOINT"]).is_none() {
            builder = builder.with_use_azure_cli(true);
            "the login of the Azure command line tool".into()
        } else {
            builder = application(builder, &|_| None);
            "this machine, as neither `storage` nor the environment (AZURE_STORAGE_ACCOUNT_KEY, \
             AZURE_CLIENT_ID) nor the Azure command line tool has any"
                .into()
        }
    };
    let build = |o| builder.clone().with_client_options(o).build();
    // Wrong keys are noticed here, as they are not base64.
    let client = Two::build(build, http(&endpoint))
        .map_err(|_| Error::config(format!("the Azure credentials from {login} cannot be read")))?;
    Ok(Connected { client: Client::Azure(client), login })
}
