//! Where credentials come from, on servers of ours that play the parts of the clouds.

use crate::request::Patience;
use crate::testing::{serve, Reply, Request};
use crate::*;
use chrono::{DateTime, TimeDelta, Utc};
use elver_sdk::{Cancel, Error, ErrorClass};
use serde_json::{json, Value};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Variables<'a> = &'a [(&'a str, &'a str)];
type Seen = Arc<Mutex<Vec<Request>>>;

fn patience() -> Patience {
    let ms = Duration::from_millis;
    Patience { first: ms(1), longest: ms(5), total: ms(20), unknown: ms(20) }
}

fn open(address: &str, settings: Value, env: Variables<'_>) -> elver_sdk::Result<Arc<dyn Objects>> {
    let mut storage = Storage::default();
    storage.add(address, settings)?;
    let env = |name: &str| env.iter().find(|(n, _)| *n == name).map(|(_, value)| value.to_string());
    let address = Address::parse(address).unwrap();
    Stores::new(storage.into()).at_with(&address, &env, patience(), &Cancel::default())
}

/// A store that has one object and remembers what it was asked.
fn store() -> (String, Seen) {
    let seen = Seen::default();
    let log = seen.clone();
    let address = serve(move |r| {
        log.lock().unwrap().push(r);
        Reply::new(200, "body")
            .with("etag", "\"1\"")
            .with("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT")
            .with("x-goog-generation", "7")
    });
    (address, seen)
}

/// The header with the credentials of the latest request.
fn used(store: &dyn Objects, seen: &Seen) -> String {
    assert_eq!(store.get("x", &Cancel::default()).unwrap().0, "body");
    seen.lock().unwrap().last().unwrap().header("authorization").to_owned()
}

fn fails(store: &dyn Objects) -> Error {
    match store.get("x", &Cancel::default()) {
        Err(Problem::Failed { error, .. }) => error,
        other => panic!("{other:?}"),
    }
}

/// The library does not ask twice within 0.1 seconds.
fn nap() {
    std::thread::sleep(Duration::from_millis(150));
}

fn after(seconds: i64) -> String {
    let time: DateTime<Utc> = Utc::now() + TimeDelta::seconds(seconds);
    time.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn script(folder: &Path, text: &str) -> String {
    let file = folder.join("aws");
    // Written by another process, as nobody can run a file that some thread still has open.
    let write = format!("cat > {0} <<'EOF'\n#!/bin/sh\n{text}\nEOF\nchmod +x {0}", file.display());
    assert!(std::process::Command::new("sh").args(["-c", &write]).status().unwrap().success());
    assert_ne!(file.metadata().unwrap().permissions().mode() & 0o100, 0);
    folder.display().to_string()
}

#[test]
fn aws_keys_come_from_storage_and_then_the_environment() {
    let (endpoint, seen) = store();
    let env = [
        ("AWS_ACCESS_KEY_ID", "ENVKEY"),
        ("AWS_SECRET_ACCESS_KEY", "s"),
        ("AWS_SESSION_TOKEN", "envtoken"),
        ("AWS_REGION", "eu-west-9"),
        ("AWS_ENDPOINT_URL_S3", &endpoint),
    ];
    let from_env = open("s3://b", json!({}), &env).unwrap();
    let used_env = used(&*from_env, &seen);
    assert!(used_env.contains("ENVKEY") && used_env.contains("eu-west-9"), "{used_env}");
    let last = || seen.lock().unwrap().last().unwrap().header("x-amz-security-token").to_owned();
    assert_eq!(last(), "envtoken");

    let own = json!({"access_key_id": "OWNKEY", "secret_access_key": "s", "region": "own-1"});
    let own = open("s3://b", own, &env).unwrap();
    let used_own = used(&*own, &seen);
    assert!(used_own.contains("OWNKEY") && used_own.contains("own-1"), "{used_own}");
    assert_eq!(last(), "", "the token belongs to the other keys");
}

#[test]
fn an_aws_profile_is_asked_for_with_the_tool_of_aws() {
    let (endpoint, seen) = store();
    let d = tempfile::tempdir().unwrap();
    let path = script(
        d.path(),
        &format!(
            r#"[ "$1 $2" = "configure export-credentials" ] || exit 9
echo "$5 $6" >> {}/calls
echo '{{"Version": 1, "AccessKeyId": "TOOLKEY", "SecretAccessKey": "s", "SessionToken": "t", "Expiration": "{}"}}'"#,
            d.path().display(),
            after(3600)
        ),
    );
    let calls = || std::fs::read_to_string(d.path().join("calls")).unwrap();
    let with = |settings: Value, env: Variables<'_>| {
        let mut settings = settings;
        settings["endpoint"] = endpoint.clone().into();
        let store = open("s3://b", settings, env).unwrap();
        for _ in 0..2 {
            let used = used(&*store, &seen);
            assert!(used.contains("TOOLKEY"), "{used}");
        }
    };
    with(json!({"profile": "work"}), &[("PATH", &path), ("AWS_ACCESS_KEY_ID", "x")]);
    assert_eq!(calls(), "--profile work\n", "asked once");
    with(json!({}), &[("PATH", &path), ("AWS_PROFILE", "other")]);
    let home = d.path().join("home");
    std::fs::create_dir_all(home.join(".aws")).unwrap();
    std::fs::write(home.join(".aws/config"), "").unwrap();
    with(json!({}), &[("PATH", &path), ("HOME", home.to_str().unwrap())]);
    assert_eq!(calls(), "--profile work\n--profile other\n \n");
}

#[test]
fn a_profile_that_does_not_work_says_what_to_do() {
    let d = tempfile::tempdir().unwrap();
    let message = |path: &str, profile: &str| {
        let settings = json!({"profile": profile, "endpoint": "http://127.0.0.1:1"});
        fails(&*open("s3://b", settings, &[("PATH", path)]).unwrap())
    };
    let e = message("", "work");
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains("`aws`, which was not found"), "{e}");
    let path = script(d.path(), "echo hunter2 >&2; echo hunter2; exit 1");
    let e = message(&path, "work");
    assert!(e.message.contains("aws sso login --profile work"), "{e}");
    assert!(!e.message.contains("hunter2"), "{e}");

    let mut slow = credentials::Tool::new(Some(d.path().join("aws")), None);
    script(d.path(), "exec sleep 60");
    slow.limit = Duration::from_millis(100);
    let renewed = credentials::Renewed::new(slow);
    assert_eq!(format!("{renewed:?}"), "credentials, hidden");
    let asked = runtime::wait(&Cancel::default(), async move {
        use object_store::CredentialProvider;
        renewed.get_credential().await
    });
    let seen = problem::Seen::new(&asked.unwrap().unwrap_err());
    assert!(seen.why.unwrap().contains("no answer"));
}

/// Answers like the metadata service of a machine on EC2. Every key lasts as long as `lasts` says,
/// in seconds. A key is renewed in its last minutes, and asked for twice if it is over already.
fn ec2(lasts: i64) -> (String, Arc<AtomicU64>) {
    let count = Arc::new(AtomicU64::new(0));
    let given = count.clone();
    let address = serve(move |r| match r.target.as_str() {
        "/latest/api/token" => Reply::new(200, "session"),
        "/latest/meta-data/iam/security-credentials/" => Reply::new(200, "role"),
        "/latest/meta-data/iam/security-credentials/role" => {
            let n = given.fetch_add(1, SeqCst);
            let key = json!({
                "AccessKeyId": format!("MACHINE{n}"), "SecretAccessKey": "s", "Token": "t",
                "Expiration": after(lasts),
            });
            Reply::new(200, key.to_string())
        }
        _ => Reply::new(404, ""),
    });
    (address, count)
}

#[test]
fn a_machine_on_aws_has_an_identity_which_is_renewed() {
    let (endpoint, seen) = store();
    for (lasts, second) in [(3600, "MACHINE0"), (60, "MACHINE1")] {
        let (machine, _) = ec2(lasts);
        let env = [("AWS_EC2_METADATA_SERVICE_ENDPOINT", machine.as_str())];
        let store = open("s3://b", json!({"endpoint": endpoint}), &env).unwrap();
        assert!(used(&*store, &seen).contains("MACHINE0"));
        nap();
        assert!(used(&*store, &seen).contains(second), "it lasts for {lasts}");
    }
}

#[test]
fn a_machine_without_an_identity_is_told_where_keys_may_be() {
    let (endpoint, _) = store();
    let none = serve(|_| Reply::new(404, ""));
    let env = [("AWS_EC2_METADATA_SERVICE_ENDPOINT", none.as_str())];
    let e = fails(&*open("s3://b", json!({"endpoint": endpoint}), &env).unwrap());
    assert_eq!(e.class, ErrorClass::Config);
    for part in ["found no credentials for s3://b", "`storage`", "AWS_ACCESS_KEY_ID", "AWS_PROFILE"]
    {
        assert!(e.message.contains(part), "{e}");
    }
}

/// Those that were there and cannot be had again are a problem that may pass.
#[test]
fn an_identity_that_goes_away_for_a_while_is_no_wrong_setting() {
    let (endpoint, seen) = store();
    let broken = Arc::new(AtomicU64::new(0));
    let (machine, _) = ec2(60);
    let now = broken.clone();
    let host = machine.trim_start_matches("http://").to_owned();
    let front = serve(move |r| match now.load(SeqCst) {
        0 => testing::forward(&host, &r).unwrap(),
        _ => Reply::new(500, ""),
    });
    let env = [("AWS_EC2_METADATA_SERVICE_ENDPOINT", front.as_str())];
    let store = open("s3://b", json!({"endpoint": endpoint}), &env).unwrap();
    used(&*store, &seen);
    nap();
    broken.store(1, SeqCst);
    let e = fails(&*store);
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
}

#[test]
fn a_container_and_a_web_identity_work() {
    let (endpoint, seen) = store();
    let d = tempfile::tempdir().unwrap();
    let file = d.path().join("token");
    std::fs::write(&file, "jwt").unwrap();
    let file = file.to_str().unwrap();
    let container = serve(|r| {
        assert_eq!(r.header("authorization"), "jwt");
        let key = json!({
            "AccessKeyId": "CONTAINER", "SecretAccessKey": "s", "Token": "t",
            "Expiration": after(3600),
        });
        Reply::new(200, key.to_string())
    });
    let env = [
        ("AWS_CONTAINER_CREDENTIALS_FULL_URI", container.as_str()),
        ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", file),
    ];
    let store = open("s3://b", json!({"endpoint": endpoint}), &env).unwrap();
    assert!(used(&*store, &seen).contains("CONTAINER"));

    let sts = serve(|r| {
        let body = String::from_utf8(r.body).unwrap();
        assert!(body.contains("AssumeRoleWithWebIdentity") && body.contains("=jwt"), "{body}");
        assert_eq!(r.headers.get("authorization"), None);
        Reply::new(200, assumed("WEBKEY", "AssumeRoleWithWebIdentity"))
    });
    let env = [
        ("AWS_WEB_IDENTITY_TOKEN_FILE", file),
        ("AWS_ROLE_ARN", "arn:aws:iam::1:role/x"),
        ("AWS_ENDPOINT_URL_STS", sts.as_str()),
    ];
    let store = open("s3://b", json!({"endpoint": endpoint}), &env).unwrap();
    assert!(used(&*store, &seen).contains("WEBKEY"));
    std::fs::remove_file(file).unwrap();
    let e = fails(&*open("s3://b", json!({"endpoint": endpoint}), &env).unwrap());
    assert!(e.message.contains("token file of the role cannot be read"), "{e}");
}

fn assumed(key: &str, action: &str) -> String {
    format!(
        "<{action}Response><{action}Result><Credentials><AccessKeyId>{key}</AccessKeyId>\
         <SecretAccessKey>s</SecretAccessKey><SessionToken>t/+=</SessionToken>\
         <Expiration>{}</Expiration></Credentials></{action}Result></{action}Response>",
        after(3600)
    )
}

#[test]
fn a_role_is_taken_on_with_other_keys() {
    let (endpoint, seen) = store();
    let asked = Seen::default();
    let log = asked.clone();
    let sts = serve(move |r| {
        let body = String::from_utf8(r.body.clone()).unwrap();
        log.lock().unwrap().push(r);
        match body.contains("role%2Fgood") {
            true => Reply::new(200, assumed("ROLEKEY", "AssumeRole")),
            false => Reply::new(
                403,
                "<Error><Code>AccessDenied</Code><Message>hunter2</Message></Error>",
            ),
        }
    });
    let with = |role: &str, sts: &str, env: bool| {
        let settings = json!({"role": format!("arn:aws:iam::1:role/{role}"), "endpoint": endpoint});
        let mut all = vec![("AWS_ENDPOINT_URL_STS", sts)];
        if env {
            all.extend([("AWS_ACCESS_KEY_ID", "FIRST"), ("AWS_SECRET_ACCESS_KEY", "s")]);
        } else {
            all.push(("AWS_EC2_METADATA_SERVICE_ENDPOINT", "http://127.0.0.1:1"));
        }
        open("s3://b", settings, &all).unwrap()
    };
    let store = with("good", &sts, true);
    for _ in 0..2 {
        assert!(used(&*store, &seen).contains("ROLEKEY"));
    }
    let asked = asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 1, "once for an hour");
    assert!(asked[0].header("authorization").contains("FIRST"));
    assert!(asked[0].header("authorization").contains("/sts/aws4_request"));

    let e = fails(&*with("bad", &sts, true));
    assert!(e.message.contains("refused the role") && e.message.contains("AccessDenied"), "{e}");
    assert!(!e.message.contains("hunter2"), "{e}");
    let e = fails(&*with("good", "http://127.0.0.1:1", true));
    assert!(e.message.contains("did not answer"), "{e}");
    let e = fails(&*with("good", &sts, false));
    assert!(e.message.contains("to take on a role: "), "{e}");
}

#[test]
fn google_files_are_checked_before_anything_is_sent() {
    let d = tempfile::tempdir().unwrap();
    let write = |text: &str| {
        let file = d.path().join("c.json");
        std::fs::write(&file, text).unwrap();
        file.display().to_string()
    };
    for (text, part) in [
        ("hunter2", "which would be JSON"),
        (r#"{"type": "external_account"}"#, "does not support yet"),
        (r#"{"type": "hunter2"}"#, "a kind that Elver does not know"),
        (r#"{"type": "service_account"}"#, "cannot be used"),
    ] {
        let e = open("gs://b", json!({"credentials": write(text)}), &[]).err().expect(text);
        assert!(e.message.contains(part) && !e.message.contains("hunter2"), "{e}");
    }
    let missing = [("GOOGLE_APPLICATION_CREDENTIALS", "/no/such/file")];
    let e = open("gs://b", json!({}), &missing).err().unwrap();
    assert!(e.message.contains("(GOOGLE_APPLICATION_CREDENTIALS)"), "{e}");
    assert!(e.message.contains("cannot be read"), "{e}");
    let home = d.path().join(".config/gcloud");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("application_default_credentials.json"), "{}").unwrap();
    let home = [("HOME", d.path().to_str().unwrap())];
    let e = open("gs://b", json!({}), &home).err().unwrap();
    assert!(e.message.contains("login of `gcloud`"), "{e}");
}

/// The library looks for the address of the metadata service in the environment of the process, so
/// this is the only test that may use it.
#[test]
fn a_machine_on_google_has_an_identity_which_is_renewed() {
    let (endpoint, seen) = store();
    let lasts = Arc::new(AtomicU64::new(3600));
    let (seconds, count) = (lasts.clone(), AtomicU64::new(0));
    let machine = serve(move |r| {
        assert_eq!(r.header("metadata-flavor"), "Google");
        let seconds = seconds.load(SeqCst);
        if seconds == 0 {
            return Reply::new(404, "");
        }
        let n = count.fetch_add(1, SeqCst);
        let token = json!({
            "access_token": format!("token{n}"), "expires_in": seconds, "token_type": "Bearer",
        });
        Reply::new(200, token.to_string())
    });
    let host = machine.trim_start_matches("http://");
    std::env::set_var("GCE_METADATA_HOST", host);
    std::env::set_var("GCE_METADATA_IP", host);
    let new = || open("gs://b", json!({"endpoint": endpoint}), &[]).unwrap();
    let store = new();
    assert_eq!(used(&*store, &seen), "Bearer token0");
    assert_eq!(used(&*store, &seen), "Bearer token0");
    lasts.store(1, SeqCst);
    let store = new();
    let first = used(&*store, &seen);
    nap();
    assert_ne!(used(&*store, &seen), first);
    lasts.store(0, SeqCst);
    let e = fails(&*new());
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains("found no credentials for gs://b"), "{e}");
}

#[test]
fn azure_has_keys_applications_and_machines() {
    let (endpoint, seen) = store();
    let tokens = serve(|r| {
        let who = match (r.method.as_str(), r.header("metadata")) {
            ("GET", "true") => "machine".to_owned(),
            _ => {
                assert!(r.target.contains("/ten/"), "{}", r.target);
                let body = String::from_utf8(r.body).unwrap();
                if body.contains("client_secret=wrong") {
                    return Reply::new(401, r#"{"error": "hunter2"}"#);
                }
                body.split('&').find_map(|p| p.strip_prefix("client_id=")).unwrap().to_owned()
            }
        };
        let token = json!({
            "access_token": who, "expires_in": 3600, "expires_on": "4000000000",
            "token_type": "Bearer", "not_before": "0", "resource": "r",
        });
        Reply::new(200, token.to_string())
    });
    let host = [("AZURE_AUTHORITY_HOST", tokens.as_str())];
    let with = |settings: Value, env: Variables<'_>| {
        let mut all = json!({"account": "a", "endpoint": format!("{endpoint}/a")});
        all.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
        let env: Vec<_> = env.iter().chain(&host).copied().collect();
        open("az://c", all, &env).unwrap()
    };
    let key = used(&*with(json!({"account_key": "aGk="}), &[]), &seen);
    assert!(key.starts_with("SharedKey a:"), "{key}");
    let key = used(&*with(json!({}), &[("AZURE_STORAGE_ACCOUNT_KEY", "aGk=")]), &seen);
    assert!(key.starts_with("SharedKey a:"), "{key}");
    for (settings, env) in [
        (json!({"sas_token": "?sv=1&sig=abc%3D"}), &[][..]),
        (json!({}), &[("AZURE_STORAGE_SAS_TOKEN", "sv=1&sig=abc%3D")]),
    ] {
        assert_eq!(used(&*with(settings, env), &seen), "");
        assert!(seen.lock().unwrap().last().unwrap().target.contains("sig=abc%3D"));
    }
    let app = json!({"client_id": "app", "tenant_id": "ten", "client_secret": "s"});
    assert_eq!(used(&*with(app, &[]), &seen), "Bearer app");
    let env =
        [("AZURE_CLIENT_ID", "env"), ("AZURE_TENANT_ID", "ten"), ("AZURE_CLIENT_SECRET", "s")];
    assert_eq!(used(&*with(json!({}), &env), &seen), "Bearer env");
    assert_eq!(used(&*with(json!({}), &[("IDENTITY_ENDPOINT", &tokens)]), &seen), "Bearer machine");

    let wrong = json!({"client_id": "app", "tenant_id": "ten", "client_secret": "wrong"});
    let e = fails(&*with(wrong, &[]));
    assert!(e.message.contains("found no credentials for az://c"), "{e}");
    assert!(!e.message.contains("hunter2"), "{e}");

    for (settings, part) in [
        (json!({}), "AZURE_STORAGE_ACCOUNT_NAME"),
        (json!({"account": "a", "account_key": "hunter2!"}), "cannot be read"),
        (json!({"account": "a", "sas_token": "hunter2"}), "sas_token"),
    ] {
        let e = open("az://c", settings, &[]).err().expect(part);
        assert!(e.message.contains(part) && !e.message.contains("hunter2"), "{e}");
    }
}

/// A server that repeats everything it was sent in its errors must not get a secret into ours.
#[test]
fn no_error_shows_a_secret() {
    let secret = "aHVudGVyMg==";
    for status in [400, 401, 403, 404, 409, 412, 416, 429, 500, 501, 503, 301, 200] {
        let endpoint = serve(move |r| {
            let all = format!("{r:?} {secret} hunter2");
            let body = format!(
                "<Error><Code>{secret}</Code><Message>{all}</Message>\
                 <RequestId>x {secret}</RequestId><Region>{secret}/</Region></Error>"
            );
            Reply::new(status, body).with("x-ms-error-code", secret)
        });
        for (address, name) in [
            ("s3://b", "secret_access_key"),
            ("s3://b", "session_token"),
            ("az://c", "account_key"),
            ("az://c", "sas_token"),
            ("az://c", "client_secret"),
            ("https://", "headers"),
            ("https://", "query"),
        ] {
            let mut address = address.to_owned();
            let mut all = match &address[..5] {
                "s3://" => json!({
                    "access_key_id": "id", "secret_access_key": secret, "endpoint": endpoint,
                }),
                "az://" => json!({"account": "a", "endpoint": format!("{endpoint}/a")}),
                _ => {
                    address = format!("{endpoint}/x");
                    json!({"allow_http": true})
                }
            };
            all[name] = match name {
                "headers" => json!({"Authorization": format!("Bearer {secret}")}),
                "sas_token" => format!("sv=1&sig={secret}").into(),
                _ => secret.into(),
            };
            if name == "client_secret" {
                (all["client_id"], all["tenant_id"]) = ("app".into(), "ten".into());
            }
            let token = [("AZURE_AUTHORITY_HOST", endpoint.as_str())];
            let store = open(&address, all, &token).unwrap();
            let c = Cancel::default();
            let object = Object {
                key: "x".into(),
                size: 9,
                version: Version { tag: "\"1\"".into(), generation: None },
            };
            let upload = Upload { key: "x".into(), id: "i".into(), parts: vec![] };
            let body = || bytes::Bytes::from_static(b"b");
            let all = [
                store.list("x/", &c).map(drop),
                store.head("x", &c).map(drop),
                store.get("x", &c).map(drop),
                store.read(&object, 0..9, &c).map(drop),
                store.put("x", body(), When::Absent, &c).map(drop),
                store.begin("x", "l", &c).map(drop),
                store.part("x", "i", 0, body(), &c).map(drop),
                store.finish(&upload, &c),
                store.give_up("x", "i", &c),
                store.delete("x", &c),
            ];
            let failed = all.iter().filter(|r| r.is_err()).count();
            assert!(failed > 0 || status == 200, "{address} {status}");
            for text in all.iter().filter_map(|r| r.as_ref().err()) {
                let text = format!("{text} {text:?}");
                assert!(!text.contains("aHVud") && !text.contains("hunter2"), "{name}: {text}");
            }
        }
    }
}
