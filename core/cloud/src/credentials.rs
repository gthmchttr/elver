//! Credentials for AWS that `object_store` cannot find by itself: profiles, which only the command
//! line tool of AWS understands in full, and roles.

use crate::problem::{plain, NoLogin};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use http::{header::CONTENT_TYPE, Method};
use object_store::aws::{AwsAuthorizer, AwsCredential, AwsCredentialProvider};
use object_store::client::{HttpClient, HttpRequest};
use object_store::CredentialProvider;
use serde::Deserialize;
use std::fmt;
use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// Signing in with a browser is not waited for, but a slow start of the tool is.
const TOOL: Duration = Duration::from_secs(30);
/// Before they expire, new ones are asked for.
const EARLY: TimeDelta = TimeDelta::minutes(5);

type Until = Option<DateTime<Utc>>;

/// One way to get credentials that last for a while.
#[async_trait]
pub(crate) trait Fetch: Send + Sync + 'static {
    /// The reason is shown to the user.
    async fn fetch(&self) -> Result<(AwsCredential, Until), String>;
}

/// Asks again when they are about to expire.
pub(crate) struct Renewed<F> {
    pub from: F,
    held: Mutex<Option<(Arc<AwsCredential>, Until)>>,
}

impl<F> Renewed<F> {
    pub fn new(from: F) -> Self {
        Self { from, held: Mutex::default() }
    }
}

impl<F> fmt::Debug for Renewed<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("credentials, hidden")
    }
}

#[async_trait]
impl<F: Fetch> CredentialProvider for Renewed<F> {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let mut held = self.held.lock().await;
        if let Some((credential, until)) = &*held {
            if until.is_none_or(|until| Utc::now() + EARLY < until) {
                return Ok(credential.clone());
            }
        }
        match self.from.fetch().await {
            Ok((new, until)) => {
                let new = Arc::new(new);
                *held = Some((new.clone(), until));
                Ok(new)
            }
            // The old ones may still do, for the last minutes.
            Err(why) => match &*held {
                Some((old, Some(until))) if Utc::now() < *until => Ok(old.clone()),
                _ => Err(NoLogin { why: Some(why), passes: false }.error()),
            },
        }
    }
}

/// The command line tool of AWS. It knows every kind of profile, also those of single sign-on.
pub(crate) struct Tool {
    /// Nothing if it is not installed.
    pub program: Option<PathBuf>,
    pub profile: Option<String>,
    pub limit: Duration,
}

/// What `aws configure export-credentials` prints.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Exported {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
    expiration: Option<String>,
}

impl Tool {
    pub fn new(program: Option<PathBuf>, profile: Option<String>) -> Self {
        Self { program, profile, limit: TOOL }
    }

    fn name(&self) -> String {
        match &self.profile {
            Some(profile) => format!("profile {profile:?}"),
            None => "default profile".into(),
        }
    }

    fn export(&self) -> Result<(AwsCredential, Until), String> {
        let missing = || {
            format!(
                "the {} needs the AWS command line tool `aws`, which was not found",
                self.name()
            )
        };
        let mut command = Command::new(self.program.as_ref().ok_or_else(missing)?);
        command.args(["configure", "export-credentials", "--format", "process"]);
        if let Some(profile) = &self.profile {
            command.args(["--profile", profile]);
        }
        // What it says about a failure may quote anything, so it is only advised to run it.
        command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::null());
        let mut child = command.spawn().map_err(|_| missing())?;
        let mut out = child.stdout.take().expect("asked for");
        let (tx, rx) = channel();
        std::thread::spawn(move || {
            let mut text = vec![];
            let read = out.read_to_end(&mut text);
            let _ = tx.send(read.map(|_| text));
        });
        let read = rx.recv_timeout(self.limit);
        if read.is_err() {
            let _ = child.kill();
        }
        let ended = child.wait();
        let Ok(Ok(text)) = read else {
            let limit = self.limit.as_secs();
            return Err(format!("the AWS command line tool gave no answer within {limit} seconds"));
        };
        let exported = serde_json::from_slice::<Exported>(&text);
        let (true, Ok(found)) = (ended.is_ok_and(|e| e.success()), exported) else {
            let login = match &self.profile {
                Some(profile) => format!("aws sso login --profile {profile}"),
                None => "aws configure".into(),
            };
            return Err(format!(
                "the AWS command line tool has none for the {}; sign in again, as with `{login}`",
                self.name()
            ));
        };
        let until = found.expiration.as_deref().map(time).transpose()?;
        let credential = AwsCredential {
            key_id: found.access_key_id,
            secret_key: found.secret_access_key,
            token: found.session_token.filter(|t| !t.is_empty()),
        };
        Ok((credential, until))
    }
}

fn time(text: &str) -> Result<DateTime<Utc>, String> {
    let time = DateTime::parse_from_rfc3339(text.trim());
    Ok(time.map_err(|_| "credentials came with a time that cannot be read")?.to_utc())
}

#[async_trait]
impl Fetch for Tool {
    async fn fetch(&self) -> Result<(AwsCredential, Until), String> {
        let tool = Self {
            program: self.program.clone(),
            profile: self.profile.clone(),
            limit: self.limit,
        };
        let done = tokio::task::spawn_blocking(move || tool.export()).await;
        done.unwrap_or_else(|_| Err("asking the AWS command line tool failed".into()))
    }
}

/// How somebody shows who they are to take on a role.
pub(crate) enum Proof {
    Keys(AwsCredentialProvider),
    /// A file that is written anew from time to time, as Kubernetes does it.
    File(String),
}

/// Takes on a role.
pub(crate) struct Role {
    pub role: String,
    pub with: Proof,
    pub endpoint: String,
    pub region: String,
    pub client: HttpClient,
}

/// The text of an XML element.
fn element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let (_, rest) = xml.split_once(&format!("<{name}>"))?;
    Some(rest.split_once(&format!("</{name}>"))?.0.trim())
}

fn escaped(text: &str) -> String {
    let plain = |b: u8| b.is_ascii_alphanumeric() || b"-_.~".contains(&b);
    text.bytes()
        .map(|b| if plain(b) { (b as char).to_string() } else { format!("%{b:02X}") })
        .collect()
}

#[async_trait]
impl Fetch for Role {
    async fn fetch(&self) -> Result<(AwsCredential, Until), String> {
        let own = match &self.with {
            Proof::File(_) => None,
            Proof::Keys(with) => Some(with.get_credential().await.map_err(|e| {
                let why = crate::problem::Seen::new(&e).why;
                let why = why.unwrap_or_else(|| "found no credentials that could do it".into());
                format!("to take on a role: {why}")
            })?),
        };
        let mut body = format!(
            "Version=2011-06-15&RoleArn={}&RoleSessionName=elver&DurationSeconds=3600",
            escaped(&self.role)
        );
        match &self.with {
            Proof::File(file) => {
                let token = std::fs::read_to_string(file);
                let token = token.map_err(|_| "the token file of the role cannot be read")?;
                body += "&Action=AssumeRoleWithWebIdentity&WebIdentityToken=";
                body += &escaped(token.trim());
            }
            Proof::Keys(_) => body += "&Action=AssumeRole",
        }
        let unusable = |_| "the address for taking on a role cannot be used".to_owned();
        let mut request: HttpRequest = http::Request::builder()
            .method(Method::POST)
            .uri(format!("{}/", self.endpoint.trim_end_matches('/')))
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Bytes::from(body).into())
            .map_err(|_| unusable(()))?;
        if let Some(own) = &own {
            let signed = AwsAuthorizer::new(own, "sts", &self.region);
            signed.try_authorize(&mut request, None).map_err(|_| unusable(()))?;
        }
        let silent = |_| "AWS did not answer when asked for the role".to_owned();
        let answer = self.client.execute(request).await.map_err(|_| silent(()))?;
        let status = answer.status();
        let body = answer.into_body().bytes().await.map_err(|_| silent(()))?;
        let body = String::from_utf8_lossy(&body);
        if !status.is_success() {
            let code = element(&body, "Code").filter(|c| plain(c)).unwrap_or("no reason given");
            return Err(format!(
                "AWS refused the role ({} {code}); check its name, and that its trust \
                 policy lists who runs this",
                status.as_u16()
            ));
        }
        let part = |name| {
            element(&body, name).map(str::to_owned).ok_or("AWS gave no credentials for the role")
        };
        let credential = AwsCredential {
            key_id: part("AccessKeyId")?,
            secret_key: part("SecretAccessKey")?,
            token: Some(part("SessionToken")?),
        };
        Ok((credential, Some(time(&part("Expiration")?)?)))
    }
}
