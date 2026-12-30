//! What went wrong, in our own words. The text of the library is never shown: it may quote
//! addresses with signatures in them.

use chrono::{DateTime, Utc};
use elver_sdk::protocol::storage::{Address, Cloud};
use elver_sdk::{Error, ErrorClass};
use object_store::client::{HttpError, HttpErrorKind};
use object_store::RetryError;
use std::fmt;
use std::time::Duration;

/// How a call to a store can fail.
#[derive(Debug, Clone)]
pub enum Problem {
    /// There is no such object or upload.
    Missing,
    /// A condition was not met.
    Changed,
    Failed {
        error: Error,
        /// The store may have done it nevertheless.
        maybe: bool,
    },
}

impl std::error::Error for Problem {}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("there is no such object"),
            Self::Changed => f.write_str("the object was changed"),
            Self::Failed { error, .. } => error.fmt(f),
        }
    }
}

impl Problem {
    /// For whoever reads an object that was there before.
    pub fn reading(self, address: &Address) -> Error {
        match self {
            Self::Missing | Self::Changed => {
                let why = "changed while it was read; nothing from it is loaded";
                Error::new(ErrorClass::Transient, format!("{address} {why}"))
            }
            Self::Failed { error, .. } => error,
        }
    }

    /// Where `Missing` and `Changed` make no sense.
    pub(crate) fn unexpected(self, address: &Address) -> Error {
        match self {
            Self::Missing => Error::fatal(format!("{address} is gone")),
            Self::Changed => Error::fatal(format!("{address} was changed by someone else")),
            Self::Failed { error, .. } => error,
        }
    }

    pub(crate) fn cancelled(maybe: bool) -> Self {
        Self::Failed { error: Error::cancelled(), maybe }
    }
}

/// There are no credentials. This is on its way through the library.
#[derive(Debug)]
pub(crate) struct NoLogin {
    /// In words of ours.
    pub why: Option<String>,
    /// Whoever hands them out did not answer, and may the next time.
    pub passes: bool,
}

impl fmt::Display for NoLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no credentials")
    }
}
impl std::error::Error for NoLogin {}

impl NoLogin {
    pub fn error(self) -> object_store::Error {
        object_store::Error::Generic { store: "store", source: Box::new(self) }
    }
}

/// An error from asking for credentials, which must not look like one of the store.
pub(crate) fn login(error: object_store::Error) -> object_store::Error {
    let seen = Seen::new(&error);
    if seen.kind == Kind::NoLogin {
        return error;
    }
    NoLogin { why: None, passes: seen.passes() }.error()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum What {
    List,
    Read,
    Write,
    GiveUp,
    Delete,
}

impl What {
    fn permission(self, cloud: Cloud) -> &'static str {
        match (cloud, self) {
            (Cloud::S3, Self::List) => "s3:ListBucket",
            (Cloud::S3, Self::Read) => "s3:GetObject",
            (Cloud::S3, Self::Write) => "s3:PutObject",
            (Cloud::S3, Self::GiveUp) => "s3:AbortMultipartUpload",
            (Cloud::S3, Self::Delete) => "s3:DeleteObject",
            (Cloud::Gcs, Self::List) => "storage.objects.list",
            (Cloud::Gcs, Self::Read) => "storage.objects.get",
            (Cloud::Gcs, Self::Write) => "storage.objects.create and storage.objects.delete",
            (Cloud::Gcs, Self::GiveUp) => "storage.multipartUploads.abort",
            (Cloud::Gcs, Self::Delete) => "storage.objects.delete",
            (Cloud::Azure, Self::List | Self::Read) => "the role Storage Blob Data Reader",
            (Cloud::Azure, _) => "the role Storage Blob Data Contributor",
            (Cloud::Web, _) => "access to it",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Missing,
    NoBucket,
    Changed,
    NoLogin,
    BadLogin,
    BadClock,
    Forbidden,
    WrongRegion,
    Throttled,
    /// Broken in a way that often passes.
    Busy,
    /// The library cannot make sense of the answer.
    Unreadable,
    /// It never got to the store.
    Unreachable,
    /// Names the library cannot handle.
    Name,
    Refused,
}

/// One failed request, reduced to what may be shown.
#[derive(Debug, Clone)]
pub struct Seen {
    pub kind: Kind,
    status: Option<u16>,
    code: Option<String>,
    request: Option<String>,
    region: Option<String>,
    /// Only text of ours.
    pub why: Option<String>,
    login_passes: bool,
    /// How long the server wants us to wait.
    pub pause: Option<Duration>,
}

/// `Retry-After`: seconds, or a date.
fn pause(text: &str) -> Option<Duration> {
    let text = text.trim();
    let seconds = text.parse().ok().or_else(|| {
        let until = DateTime::parse_from_rfc2822(text).ok()?;
        u64::try_from(until.timestamp() - Utc::now().timestamp()).ok()
    });
    seconds.filter(|s| *s > 0).map(Duration::from_secs)
}

/// The content of an XML element, if it is a harmless word.
fn word(body: &str, name: &str) -> Option<String> {
    let (_, rest) = body.split_once(&format!("<{name}>"))?;
    let text = rest.split('<').next()?.trim();
    plain(text).then(|| text.to_owned())
}

/// Whether this can only be a code or a name.
pub(crate) fn plain(text: &str) -> bool {
    let ok = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    !text.is_empty() && text.len() <= 64 && text.chars().all(ok)
}

impl Seen {
    fn kind(kind: Kind) -> Self {
        Self {
            kind,
            status: None,
            code: None,
            request: None,
            region: None,
            why: None,
            login_passes: false,
            pause: None,
        }
    }

    /// With what the header `Retry-After` says.
    pub fn pause(self, header: Option<&str>) -> Self {
        Self { pause: header.and_then(pause), ..self }
    }

    /// The answer is broken, which may be over the next time.
    pub fn garbled() -> Self {
        Self::kind(Kind::Unreadable)
    }

    /// From a web server.
    pub fn status(status: u16) -> Self {
        let seen = Self { status: Some(status), ..Self::kind(Kind::Refused) };
        let kind = match status {
            410 => Kind::Missing,
            301..=399 => Kind::Refused,
            _ => seen.by_status().unwrap_or(Kind::Refused),
        };
        Self { kind, ..seen }
    }

    pub fn refused(why: &str) -> Self {
        Self { why: Some(why.into()), ..Self::kind(Kind::Refused) }
    }

    /// No answer, or a broken one.
    pub fn web(error: &reqwest::Error) -> Self {
        Self::kind(if error.is_connect() { Kind::Unreachable } else { Kind::Busy })
    }

    pub fn new(error: &object_store::Error) -> Self {
        use object_store::Error as E;
        let mut seen = Self::kind(Kind::Busy);
        let mut at: Option<&(dyn std::error::Error + 'static)> = Some(error);
        let (mut http, mut redirect) = (None, false);
        while let Some(e) = at {
            if let Some(e) = e.downcast_ref::<NoLogin>() {
                (seen.why, seen.login_passes) = (e.why.clone(), e.passes);
                seen.kind = Kind::NoLogin;
                return seen;
            }
            if let Some(e) = e.downcast_ref::<RetryError>() {
                seen.status = e.status().map(|s| s.as_u16());
                let body = e.body().unwrap_or_default();
                seen.code = word(body, "Code");
                seen.request = word(body, "RequestId");
                seen.region = word(body, "Region");
                redirect = seen.status.is_none();
            }
            if let Some(e) = e.downcast_ref::<HttpError>() {
                http = Some(e.kind());
            }
            at = e.source();
        }
        seen.kind = seen.by_code().or_else(|| seen.by_status()).unwrap_or(match (error, http) {
            (_, Some(HttpErrorKind::Connect)) => Kind::Unreachable,
            (_, Some(HttpErrorKind::InvalidRequest)) => Kind::Refused,
            (_, Some(_)) => Kind::Busy,
            // The library got an answer without an address to go to, which S3 gives for a bucket
            // in another region.
            _ if redirect => Kind::WrongRegion,
            (E::NotFound { .. }, _) => Kind::Missing,
            (E::AlreadyExists { .. } | E::Precondition { .. } | E::NotModified { .. }, _) => {
                Kind::Changed
            }
            (E::PermissionDenied { .. }, _) => Kind::Forbidden,
            (E::Unauthenticated { .. }, _) => Kind::BadLogin,
            (E::InvalidPath { .. }, _) => Kind::Name,
            (E::NotSupported { .. } | E::NotImplemented { .. }, _) => Kind::Refused,
            _ => Kind::Unreadable,
        });
        seen
    }

    fn by_code(&self) -> Option<Kind> {
        Some(match self.code.as_deref()? {
            "NoSuchBucket" | "ContainerNotFound" | "ContainerBeingDeleted" | "AccountNotFound" => {
                Kind::NoBucket
            }
            // On Azure an upload is a list of blocks, and one that is gone is a wrong list.
            "NoSuchUpload" | "NoSuchKey" | "BlobNotFound" | "InvalidPart" | "InvalidBlockList"
            | "InvalidBlockId" => Kind::Missing,
            "PreconditionFailed" | "ConditionNotMet" | "BlobAlreadyExists" => Kind::Changed,
            "SlowDown" | "ServerBusy" | "TooManyRequests" | "RequestLimitExceeded" => {
                Kind::Throttled
            }
            // Someone else writes the same object right now.
            "ConditionalRequestConflict"
            | "OperationAborted"
            | "InternalError"
            | "RequestTimeout"
            | "ServiceUnavailable"
            | "OperationTimedOut" => Kind::Busy,
            "ExpiredToken"
            | "InvalidToken"
            | "TokenRefreshRequired"
            | "InvalidAccessKeyId"
            | "SignatureDoesNotMatch"
            | "AuthenticationFailed"
            | "InvalidAuthenticationInfo"
            | "AuthenticationRequired" => Kind::BadLogin,
            "RequestTimeTooSkewed" => Kind::BadClock,
            "PermanentRedirect"
            | "TemporaryRedirect"
            | "AuthorizationHeaderMalformed"
            | "IllegalLocationConstraintException" => Kind::WrongRegion,
            _ => return None,
        })
    }

    fn by_status(&self) -> Option<Kind> {
        Some(match self.status? {
            404 => Kind::Missing,
            409 | 412 | 304 => Kind::Changed,
            401 => Kind::BadLogin,
            403 => Kind::Forbidden,
            301 | 302 | 307 | 308 => Kind::WrongRegion,
            429 | 503 => Kind::Throttled,
            408 => Kind::Busy,
            // Trying again cannot help with something the store does not have.
            501 => Kind::Refused,
            500.. => Kind::Busy,
            _ => Kind::Refused,
        })
    }

    pub fn passes(&self) -> bool {
        let passing = [Kind::Throttled, Kind::Busy, Kind::Unreachable, Kind::Unreadable];
        passing.contains(&self.kind) || self.login_passes
    }

    pub fn unreadable(&self) -> bool {
        self.kind == Kind::Unreadable
    }

    pub fn no_login(&self) -> bool {
        self.kind == Kind::NoLogin
    }

    pub fn throttled(&self) -> bool {
        self.kind == Kind::Throttled
    }

    pub fn unreachable(&self) -> bool {
        self.kind == Kind::Unreachable
    }

    /// The store may have done it although it did not say so.
    pub fn maybe(&self) -> bool {
        self.kind == Kind::Busy
            || self.kind == Kind::Unreadable
            || (self.kind == Kind::Throttled && self.status == Some(503))
    }

    fn answer(&self) -> String {
        let status = self.status.map(|s| s.to_string());
        let request = self.request.as_ref().map(|r| format!(", request {r}"));
        let words: Vec<_> = status.into_iter().chain(self.code.clone()).collect();
        match words.is_empty() {
            true => String::new(),
            false => format!(" ({}{})", words.join(" "), request.unwrap_or_default()),
        }
    }

    /// `login` says which credentials were used.
    pub fn problem(&self, store: &Address, what: What, login: &str) -> Problem {
        let answer = self.answer();
        let config = |why: String| Error::config(why);
        let passing = |why: String| Error::new(ErrorClass::Transient, why);
        let error = match self.kind {
            // A listing finds nothing in a bucket that is empty, so this is the bucket.
            Kind::Missing if what != What::List => return Problem::Missing,
            Kind::Changed => return Problem::Changed,
            Kind::Missing | Kind::NoBucket => {
                let bucket = if store.cloud == Cloud::Azure { "container" } else { "bucket" };
                config(format!("the {bucket} {store} does not exist{answer}"))
            }
            Kind::NoLogin => {
                let why = self.why.clone();
                let why = why.unwrap_or_else(|| format!("got none from {login}"));
                config(format!("found no credentials for {store}: {why}"))
            }
            Kind::BadLogin | Kind::Forbidden if store.cloud == Cloud::Web => {
                config(format!("{store} needs a login{answer}: {login}"))
            }
            Kind::BadLogin => config(format!(
                "{store} does not accept the credentials{answer}, which came from {login}; they \
                 may be wrong or expired"
            )),
            Kind::BadClock => config(format!(
                "{store} refuses requests because the clock of this machine is wrong{answer}"
            )),
            Kind::Forbidden => config(format!(
                "no permission{answer}: on {store} the credentials from {login} need {}",
                what.permission(store.cloud)
            )),
            Kind::WrongRegion => config(match &self.region {
                Some(region) => format!(
                    "{store} is in the region {region}{answer}: set `region: {region}` for it \
                     under `storage`"
                ),
                None => format!(
                    "{store} is in another region{answer}: set the right `region` for it under \
                     `storage`"
                ),
            }),
            Kind::Throttled => passing(format!("{store} is slowing us down{answer}")),
            Kind::Unreachable if store.cloud == Cloud::Web => {
                passing(format!("cannot connect to {store}; check the address and the network"))
            }
            Kind::Unreachable => passing(format!(
                "cannot connect to {store}; check the network, and `endpoint` if you set one"
            )),
            Kind::Busy if answer.is_empty() => {
                passing(format!("the connection to {store} broke, or it did not answer in time"))
            }
            Kind::Busy => passing(format!("{store} has a problem{answer}")),
            Kind::Unreadable => {
                Error::fatal(format!("{store} gave an answer that cannot be understood{answer}"))
            }
            Kind::Name => config(format!(
                "{store} has an object whose name cannot be used here, such as one with // in it"
            )),
            Kind::Refused => match &self.why {
                Some(why) => config(format!("{store} cannot be read: {why}")),
                None => Error::fatal(format!("{store} refused a request{answer}")),
            },
        };
        Problem::Failed { error, maybe: self.maybe() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(store: &str, what: What, seen: &Seen) -> (ErrorClass, String) {
        let store = Address::parse(store).unwrap();
        match seen.problem(&store, what, "`storage`") {
            Problem::Failed { error, .. } => (error.class, error.message),
            other => panic!("{other:?}"),
        }
    }

    /// As the library gives it to us, but for the status, which it keeps to itself.
    fn coded(code: &str) -> Seen {
        let mut seen = Seen { code: Some(code.into()), ..Seen::kind(Kind::Busy) };
        seen.kind = seen.by_code().expect(code);
        seen
    }

    #[test]
    fn a_pause_is_seconds_or_a_date() {
        let read = |text: &str| Seen::status(429).pause(Some(text)).pause;
        assert_eq!(read(" 42 "), Some(Duration::from_secs(42)));
        let later = (Utc::now() + Duration::from_secs(100)).format("%a, %d %b %Y %H:%M:%S GMT");
        let left = read(&later.to_string()).unwrap().as_secs();
        assert!((95..=100).contains(&left), "{left}");
        for nothing in ["0", "soon", "-3", "Sun, 06 Nov 1994 08:49:37 GMT"] {
            assert_eq!(read(nothing), None, "{nothing}");
        }
    }

    #[test]
    fn a_code_says_what_to_do() {
        use ErrorClass::{Config, Fatal, Transient};
        for (code, class, part) in [
            ("NoSuchBucket", Config, "the bucket s3://b does not exist (NoSuchBucket)"),
            ("ExpiredToken", Config, "came from `storage`; they may be wrong or expired"),
            ("RequestTimeTooSkewed", Config, "the clock of this machine is wrong"),
            ("AuthorizationHeaderMalformed", Config, "set the right `region`"),
            ("SlowDown", Transient, "s3://b is slowing us down (SlowDown)"),
            ("InternalError", Transient, "s3://b has a problem (InternalError)"),
        ] {
            let (is, message) = message("s3://b", What::Read, &coded(code));
            assert_eq!(is, class, "{code}");
            assert!(message.contains(part), "{message}");
        }
        let region = Seen { region: Some("eu-west-9".into()), ..coded("PermanentRedirect") };
        let (_, text) = message("s3://b", What::Read, &region);
        assert!(text.contains("set `region: eu-west-9` for it"), "{text}");
        let (_, text) = message("s3://b", What::Read, &Seen::kind(Kind::Unreachable));
        assert!(text.contains("and `endpoint` if you set one"), "{text}");
        let (_, text) = message("s3://b", What::Read, &Seen::kind(Kind::Name));
        assert!(text.contains("name cannot be used here"), "{text}");
        let (class, text) = message("s3://b", What::Read, &Seen::status(400));
        assert_eq!((class, &*text), (Fatal, "s3://b refused a request (400)"));
        let (_, text) = message("az://b", What::List, &Seen::status(404));
        assert_eq!(text, "the container az://b does not exist (404)");
    }

    #[test]
    fn a_missing_permission_is_named() {
        let all = [What::List, What::Read, What::Write, What::GiveUp, What::Delete];
        for (store, parts) in [
            (
                "s3://b",
                [
                    "s3:ListBucket",
                    "s3:GetObject",
                    "s3:PutObject",
                    "s3:AbortMultipartUpload",
                    "s3:DeleteObject",
                ],
            ),
            (
                "gs://b",
                [
                    "objects.list",
                    "objects.get",
                    "objects.create and storage.objects.delete",
                    "multipartUploads.abort",
                    "objects.delete",
                ],
            ),
            ("az://b", ["Reader", "Reader", "Contributor", "Contributor", "Contributor"]),
        ] {
            for (what, part) in all.iter().zip(parts) {
                let (class, text) = message(store, *what, &Seen::status(403));
                assert_eq!(class, ErrorClass::Config);
                assert!(text.starts_with("no permission (403)") && text.contains(part), "{text}");
            }
        }
    }

    /// Whatever the store may have done nevertheless is to be looked at again.
    #[test]
    fn only_some_answers_leave_it_open() {
        for (status, maybe, passes) in [
            (500, true, true),
            (502, true, true),
            (503, true, true),
            (429, false, true),
            (408, true, true),
            (403, false, false),
            (501, false, false),
        ] {
            let seen = Seen::status(status);
            assert_eq!((seen.maybe(), seen.passes()), (maybe, passes), "{status}");
        }
    }

    #[test]
    fn what_happened_to_an_object_is_told_by_its_address() {
        let address = Address::parse("s3://b/x.csv").unwrap();
        let failed = || Problem::Failed { error: Error::fatal("why"), maybe: false };
        assert_eq!(failed().to_string(), "why");
        assert_eq!(Problem::Missing.to_string(), "there is no such object");
        assert_eq!(Problem::Changed.to_string(), "the object was changed");
        assert_eq!(failed().reading(&address).message, "why");
        assert_eq!(failed().unexpected(&address).message, "why");
        assert_eq!(Problem::Missing.unexpected(&address).message, "s3://b/x.csv is gone");
        let changed = Problem::Changed.unexpected(&address).message;
        assert_eq!(changed, "s3://b/x.csv was changed by someone else");
        assert_eq!(NoLogin { why: None, passes: false }.to_string(), "no credentials");
    }
}
