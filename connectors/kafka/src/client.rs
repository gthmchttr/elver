//! Connections: how to reach the servers, what their errors mean, and calls that can be cancelled.

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use futures_executor::block_on;
use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::client::Client;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::KafkaError;
use rdkafka::producer::{NoCustomPartitioner, ProducerContext};
use rdkafka::types::RDKafkaErrorCode as Code;
use rdkafka::{ClientConfig, ClientContext};
use serde_json::Value;
use std::path::Path;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// For one answer of a server that can be reached.
pub const ANSWER: Duration = Duration::from_secs(30);
/// Before a server counts as out of reach.
const REACH: Duration = Duration::from_secs(10);
/// How often a wait looks at what else has happened.
pub const TICK: Duration = Duration::from_millis(100);

/// Never derive `Debug`: it holds the password.
#[derive(Clone)]
pub struct Cluster {
    brokers: String,
    tls: bool,
    login: Option<(String, String, String)>,
    ca_cert: Option<String>,
    client_cert: Option<(String, String)>,
    /// Topics begin with it, and streams are called by what comes after it.
    pub prefix: String,
}

pub fn settings() -> Vec<Setting> {
    use SettingKind::{Bool, Text};
    let sasl = ["plain", "scram-sha-256", "scram-sha-512"].map(String::from).to_vec();
    let on = Setting::optional;
    let all = [
        Setting::required("brokers", Text, "one or more servers, like kafka1:9092,kafka2:9092"),
        on("user", Text, "name to log in with"),
        on("password", Text, "password of the user").secret(),
        on("sasl", SettingKind::Choice { options: sasl }, "how to log in").default("plain"),
        on("tls", Bool, "encrypt the connection; default: true with a user, false without"),
        on("prefix", Text, "only topics that begin like this, and streams are called by the rest"),
        on("ca_cert", Text, "PEM file of the authority to trust; default: those of the system"),
        on("client_cert", Text, "PEM file with a client certificate; needs client_key"),
        on("client_key", Text, "PEM file with the key of the client certificate"),
    ];
    all.into_iter().map(Setting::shared).collect()
}

impl Cluster {
    pub fn new(config: &Value) -> Result<Self> {
        let text = |name: &str| config[name].as_str().map(String::from);
        let both = |a: &str, b: &str| match (text(a), text(b)) {
            (Some(a), Some(b)) => Ok(Some((a, b))),
            (None, None) => Ok(None),
            _ => Err(Error::config(format!("{a} and {b} must be set together"))),
        };
        let login = both("user", "password")?;
        let tls = config["tls"].as_bool().unwrap_or(login.is_some());
        let ca_cert = text("ca_cert");
        let client_cert = both("client_cert", "client_key")?;
        if !tls && (ca_cert.is_some() || client_cert.is_some()) {
            return Err(Error::config("certificates are of no use without tls: true"));
        }
        let files = client_cert.iter().flat_map(|(a, b)| [a, b]).chain(&ca_cert);
        for file in files {
            if !Path::new(file).is_file() {
                return Err(Error::config(format!("there is no file {file:?}")));
            }
        }
        let brokers = text("brokers").unwrap_or_default();
        if brokers.trim().is_empty() || brokers.contains("://") {
            return Err(Error::config("brokers must look like kafka1:9092,kafka2:9092"));
        }
        let how = text("sasl").unwrap_or_default().to_uppercase();
        let login = login.map(|(user, password)| (how, user, password));
        let prefix = text("prefix").unwrap_or_default();
        Ok(Self { brokers, tls, login, ca_cert, client_cert, prefix })
    }

    pub fn config(&self) -> ClientConfig {
        let mut config = ClientConfig::new();
        let protocol = match (&self.login, self.tls) {
            (None, false) => "plaintext",
            (None, true) => "ssl",
            (Some(_), false) => "sasl_plaintext",
            (Some(_), true) => "sasl_ssl",
        };
        config
            .set("bootstrap.servers", &self.brokers)
            .set("client.id", "elver")
            .set("security.protocol", protocol)
            .set("allow.auto.create.topics", "false")
            .set("reconnect.backoff.max.ms", "1000")
            .set("topic.metadata.refresh.sparse", "true");
        if self.tls {
            config.set("ssl.ca.location", self.ca_cert.as_deref().unwrap_or("probe"));
        }
        if let Some((cert, key)) = &self.client_cert {
            config.set("ssl.certificate.location", cert).set("ssl.key.location", key);
        }
        if let Some((how, user, password)) = &self.login {
            config.set("sasl.mechanism", how);
            config.set("sasl.username", user).set("sasl.password", password);
        }
        config
    }

    /// Reads without a group: where it is, is known by us alone.
    pub fn consumer(&self, committed: bool) -> Result<Reader> {
        let mut config = self.config();
        config
            // The library wants a name. Nothing is ever joined or stored under it.
            .set("group.id", "elver")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("enable.partition.eof", "true")
            .set("auto.offset.reset", "error")
            // The server waits this long before it says that a partition has ended.
            .set("fetch.wait.max.ms", "10")
            .set("fetch.message.max.bytes", "4194304")
            .set("queued.max.messages.kbytes", "65536")
            .set("queued.min.messages", "1000000")
            // Once the queue is full. By default a second, in which it runs empty.
            .set("fetch.queue.backoff.ms", "5")
            .set("isolation.level", if committed { "read_committed" } else { "read_uncommitted" });
        Reader::new(self.clone(), config)
    }

    pub fn admin(&self) -> Result<(Arc<AdminClient<Context>>, Context)> {
        let context = Context::default();
        let admin = self.config().create_with_context(context.clone()).map_err(failed)?;
        Ok((Arc::new(admin), context))
    }

    /// Whether the server takes away rows with the key of a later one.
    pub fn compacted(&self, topic: &str, cancel: &Cancel) -> Result<bool> {
        let (admin, context) = self.admin()?;
        let name = topic.to_owned();
        context.call(cancel, move || {
            let what = ResourceSpecifier::Topic(&name);
            let options = AdminOptions::new().request_timeout(Some(ANSWER));
            let found = block_on(admin.describe_configs([&what], &options)).map_err(failed)?;
            let Some(Ok(found)) = found.into_iter().next() else {
                let why = format!("cannot see the settings of topic {name:?}");
                return Err(Error::config(why));
            };
            let policy = found.get("cleanup.policy").and_then(|e| e.value.clone());
            Ok(policy.is_some_and(|p| p.split(',').any(|p| p.trim() == "compact")))
        })
    }
}

pub struct Reader {
    pub consumer: Arc<BaseConsumer<Context>>,
    pub context: Context,
    pub cluster: Cluster,
    config: ClientConfig,
}

impl Reader {
    fn new(cluster: Cluster, config: ClientConfig) -> Result<Self> {
        let context = Context::default();
        let consumer = config.create_with_context(context.clone()).map_err(failed)?;
        Ok(Self { consumer: Arc::new(consumer), context, cluster, config })
    }

    /// A consumer without partitions gives nothing but errors, and only to who asks.
    fn call<T: Send + 'static>(
        &self,
        cancel: &Cancel,
        call: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let hear = || while self.consumer.poll(Duration::ZERO).is_some() {};
        self.context.call_and_hear(hear, cancel, call)
    }

    /// One with the same settings.
    pub fn another(&self) -> Result<Self> {
        Self::new(self.cluster.clone(), self.config.clone())
    }
}

/// Hears what goes wrong between the calls, which often says more than their own errors.
#[derive(Clone, Default)]
pub struct Context(Arc<Mutex<Heard>>);

#[derive(Default)]
struct Heard {
    last: Option<String>,
    /// Trying again is of no use.
    refused: Option<String>,
    transaction: Option<String>,
    reached: bool,
}

/// Without how long and how often it was so.
fn without_count(text: &str) -> String {
    text.split(" (after ").next().unwrap_or(text).to_owned()
}

impl ClientContext for Context {
    fn log(&self, _: RDKafkaLogLevel, about: &str, text: &str) {
        let text = text.split_once(": ").map_or(text, |(_, text)| text);
        let text = without_count(text);
        let mut heard = self.0.lock().unwrap();
        match about {
            // The only place that says why a transaction failed before its commit.
            "TXNERR" => heard.transaction = Some(text),
            // Not every failed connection is an error for `error`.
            "FAIL" if text.contains("certificate") => heard.refused = Some(text),
            "FAIL" => heard.last = Some(text),
            _ => {}
        }
    }

    fn error(&self, error: KafkaError, reason: &str) {
        let mut heard = self.0.lock().unwrap();
        let text = without_count(reason);
        match error.rdkafka_error_code() {
            Some(Code::Authentication | Code::SaslAuthenticationFailed | Code::SSL) => {
                heard.refused = Some(text);
            }
            // Says less than those before it.
            Some(Code::AllBrokersDown) => {}
            _ => heard.last = Some(text),
        }
    }
}

impl ConsumerContext for Context {}

impl ProducerContext<NoCustomPartitioner> for Context {
    type DeliveryOpaque = ();
    /// What was not delivered makes the transaction fail, so there is nothing to do here.
    fn delivery(&self, _: &rdkafka::message::DeliveryResult<'_>, _: ()) {}
}

impl Context {
    /// Why no server can be used, if that is so.
    pub fn refused(&self) -> Option<Error> {
        let why = self.0.lock().unwrap().refused.clone()?;
        Some(Error::config(format!(
            "the server refused the connection: {why}. Check user, password, sasl, tls \
             and ca_cert"
        )))
    }

    /// Why the transaction takes no more rows.
    pub fn broken(&self) -> Error {
        let why = self.0.lock().unwrap().transaction.take();
        match why {
            Some(why) if why.contains("MSG_SIZE_TOO_LARGE") => meaning(Code::MessageSizeTooLarge),
            why => {
                let why = why.unwrap_or_else(|| "a server went away".into());
                Error::new(
                    ErrorClass::Transient,
                    format!(
                        "the transaction failed: {why}. If it was open for longer than \
                         transaction_timeout, set more, or commit smaller chunks"
                    ),
                )
            }
        }
    }

    fn unreachable(&self) -> Error {
        let why = self.0.lock().unwrap().last.clone();
        let why = why.unwrap_or_else(|| "no answer".into());
        let hint = "check brokers, and tls: a server that wants it closes other connections";
        Error::new(ErrorClass::Transient, format!("cannot reach Kafka: {why}; {hint}"))
    }

    fn reached(&self) -> bool {
        self.0.lock().unwrap().reached
    }

    /// Runs a call that blocks, and stops waiting for it once cancelled or refused.
    pub fn call<T: Send + 'static>(
        &self,
        cancel: &Cancel,
        call: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.call_and_hear(|| {}, cancel, call)
    }

    /// `hear` has the library say what it has to say.
    fn call_and_hear<T: Send + 'static>(
        &self,
        hear: impl Fn(),
        cancel: &Cancel,
        call: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        cancel.check()?;
        let (tx, rx) = channel();
        let start = Instant::now();
        std::thread::spawn(move || _ = tx.send(call()));
        loop {
            match rx.recv_timeout(TICK) {
                Ok(Ok(value)) => {
                    self.0.lock().unwrap().reached = true;
                    return Ok(value);
                }
                Ok(Err(e)) if e.class == ErrorClass::Transient && !self.reached() => {
                    return Err(self.refused().unwrap_or_else(|| self.unreachable()));
                }
                Ok(Err(e)) => return Err(e),
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(Error::fatal("a call of the Kafka library failed"));
                }
                Err(RecvTimeoutError::Timeout) => hear(),
            }
            cancel.check()?;
            if let Some(refused) = self.refused() {
                return Err(refused);
            }
            if !self.reached() && start.elapsed() > REACH {
                return Err(self.unreachable());
            }
        }
    }
}

/// What the server says about a topic.
#[derive(Debug, Clone, PartialEq)]
pub struct Topic {
    pub name: String,
    pub partitions: i32,
}

impl Reader {
    /// All topics, or the one with this name if there is one.
    pub fn topics(&self, name: Option<&str>, cancel: &Cancel) -> Result<Vec<Topic>> {
        let (consumer, name) = (self.consumer.clone(), name.map(String::from));
        self.call(cancel, move || {
            let found = consumer.fetch_metadata(name.as_deref(), ANSWER).map_err(failed)?;
            let mut topics = vec![];
            for t in found.topics() {
                match t.error().map(Code::from) {
                    None => topics.push(Topic {
                        name: t.name().into(),
                        partitions: t.partitions().len() as i32,
                    }),
                    Some(Code::UnknownTopicOrPartition | Code::UnknownTopic) => {}
                    Some(code) => {
                        return Err(meaning(code).context(format!("topic {:?}", t.name())))
                    }
                }
            }
            Ok(topics)
        })
    }

    pub fn topic(&self, name: &str, cancel: &Cancel) -> Result<Topic> {
        let found = self.topics(Some(name), cancel)?.pop();
        found.ok_or_else(|| Error::config(format!("there is no topic {name:?}")))
    }

    pub fn cluster(&self, cancel: &Cancel) -> Result<String> {
        let consumer = self.consumer.clone();
        self.call(cancel, move || {
            Ok(consumer.client().fetch_cluster_id(ANSWER).unwrap_or_default())
        })
    }

    /// The first offset of a partition and the one after its last: of the committed rows, or of
    /// all, as this reader reads.
    pub fn ends(&self, topic: &str, partition: i32, cancel: &Cancel) -> Result<(i64, i64)> {
        let until = Instant::now() + ANSWER;
        loop {
            let (consumer, topic) = (self.consumer.clone(), topic.to_owned());
            let found = self.call(cancel, move || {
                match consumer.fetch_watermarks(&topic, partition, ANSWER) {
                    // As with a topic that was just created, or a server that just went away.
                    Err(e) if e.rdkafka_error_code().is_some_and(no_leader) => Ok(Err(failed(e))),
                    found => found.map(Ok).map_err(failed),
                }
            })?;
            match found {
                Err(_) if Instant::now() < until => std::thread::sleep(TICK),
                found => return found,
            }
        }
    }

    pub fn topic_ids(&self, topics: &[String], cancel: &Cancel) -> Result<Vec<Option<String>>> {
        let (consumer, topics) = (self.consumer.clone(), topics.to_vec());
        self.call(cancel, move || {
            let client: &Client<Context> = consumer.client();
            // The client is held by this closure.
            #[allow(unsafe_code)]
            let ids = unsafe { crate::topic_id::topic_ids(client.native_ptr(), &topics, ANSWER) };
            ids.map_err(meaning)
        })
    }
}

fn no_leader(code: Code) -> bool {
    matches!(code, Code::NotLeaderForPartition | Code::LeaderNotAvailable)
}

pub fn failed(e: KafkaError) -> Error {
    match (&e, e.rdkafka_error_code()) {
        (KafkaError::ClientConfig(_, why, name, _), _) => {
            Error::config(format!("the Kafka library refuses {name}: {why}"))
        }
        (KafkaError::ClientCreation(why), _) => Error::config(format!("cannot use Kafka: {why}")),
        (_, Some(code)) => meaning(code),
        _ => Error::fatal(e.to_string()),
    }
}

/// What to make of an error of the server or the library.
pub fn meaning(code: Code) -> Error {
    use ErrorClass::{BadData, Config, Fatal, PositionLost, Transient};
    let (class, hint) = match code {
        Code::TopicAuthorizationFailed => (Config, "; allow the user to use the topic"),
        Code::ClusterAuthorizationFailed => (Config, "; allow the user to use the cluster"),
        Code::TransactionalIdAuthorizationFailed => {
            (Config, "; allow the user the transactional ids that begin with \"elver.\"")
        }
        Code::GroupAuthorizationFailed => (Config, "; allow the user the group \"elver\""),
        Code::SaslAuthenticationFailed | Code::Authentication | Code::UnsupportedSASLMechanism => {
            (Config, "; check user, password and sasl")
        }
        Code::SSL => (Config, "; check tls and ca_cert"),
        Code::InvalidTransactionTimeout => (
            Config,
            "; set transaction_timeout to at most transaction.max.timeout.ms of the server",
        ),
        Code::InvalidReplicationFactor => {
            (Config, "; set replication to at most the number of servers")
        }
        Code::InvalidPartitions | Code::InvalidTopic | Code::PolicyViolation => (Config, ""),
        Code::UnknownTopic | Code::UnknownTopicOrPartition | Code::UnknownPartition => {
            (Config, "; there is no such topic or partition any more")
        }
        Code::MessageSizeTooLarge => {
            (BadData, "; a row is larger than max.message.bytes of the topic allows")
        }
        Code::OffsetOutOfRange | Code::AutoOffsetReset | Code::NoOffset => {
            (PositionLost, "; the topic does not keep what comes next any more")
        }
        Code::UnsupportedVersion | Code::UnsupportedFeature => {
            (Fatal, "; this needs Kafka 2.5 or newer")
        }
        Code::InvalidArgument | Code::InvalidConfig | Code::State | Code::Fatal => (Fatal, ""),
        _ => (Transient, ""),
    };
    Error::new(class, format!("Kafka: {code}{hint}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn settings_reach_the_library() {
        let file = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        let set = |config: Value| {
            let config = Cluster::new(&config).unwrap().config();
            let of = |name: &str| config.get(name).unwrap_or("-").to_owned();
            let names = ["security.protocol", "sasl.mechanism", "ssl.ca.location"];
            (names.map(of).join(" "), of("ssl.certificate.location"))
        };
        let user = json!({"brokers": "a:1", "user": "u", "password": "p", "sasl": "scram-sha-256"});
        assert_eq!(set(json!({"brokers": "a:1"})).0, "plaintext - -");
        assert_eq!(set(user.clone()).0, "sasl_ssl SCRAM-SHA-256 probe");
        let mut open = user;
        open["tls"] = false.into();
        assert_eq!(set(open).0, "sasl_plaintext SCRAM-SHA-256 -");
        let tls = json!({
            "brokers": "a:1", "tls": true, "ca_cert": file, "client_cert": file, "client_key": file,
        });
        assert_eq!(set(tls), (format!("ssl - {file}"), file.to_owned()));
    }

    #[test]
    fn errors_say_what_to_do() {
        for (code, class, hint) in [
            (Code::TopicAuthorizationFailed, ErrorClass::Config, "to use the topic"),
            (Code::ClusterAuthorizationFailed, ErrorClass::Config, "to use the cluster"),
            (Code::TransactionalIdAuthorizationFailed, ErrorClass::Config, "elver."),
            (Code::GroupAuthorizationFailed, ErrorClass::Config, "the group"),
            (Code::SaslAuthenticationFailed, ErrorClass::Config, "check user"),
            (Code::SSL, ErrorClass::Config, "ca_cert"),
            (Code::InvalidTransactionTimeout, ErrorClass::Config, "transaction_timeout"),
            (Code::InvalidReplicationFactor, ErrorClass::Config, "set replication"),
            (Code::PolicyViolation, ErrorClass::Config, ""),
            (Code::UnknownTopic, ErrorClass::Config, "no such topic"),
            (Code::MessageSizeTooLarge, ErrorClass::BadData, "max.message.bytes"),
            (Code::OffsetOutOfRange, ErrorClass::PositionLost, "does not keep"),
            (Code::UnsupportedVersion, ErrorClass::Fatal, "or newer"),
            (Code::State, ErrorClass::Fatal, ""),
            (Code::NotEnoughReplicas, ErrorClass::Transient, ""),
        ] {
            let e = failed(KafkaError::Global(code));
            assert!(e.class == class && e.message.contains(hint), "{code:?}: {e}");
        }
        let e = failed(KafkaError::ClientCreation("no memory".into()));
        assert!(e.message.contains("no memory"));
        assert_eq!(failed(KafkaError::Canceled).class, ErrorClass::Fatal);
    }

    #[test]
    fn what_was_heard_explains_a_failure() {
        let context = Context::default();
        assert!(context.refused().is_none());
        assert!(context.unreachable().message.contains("no answer"));
        assert!(context.broken().message.contains("a server went away"));
        context.log(RDKafkaLogLevel::Error, "FAIL", "[thrd:a]: a:1: Refused (after 2ms in state)");
        assert!(context.unreachable().message.contains("a:1: Refused; check"));
        let error = |code, why| context.error(KafkaError::Global(code), why);
        error(Code::Resolve, "no host b");
        error(Code::AllBrokersDown, "1/1 brokers are down");
        assert!(context.unreachable().message.contains("no host b"));
        context.log(RDKafkaLogLevel::Error, "TXNERR", "failed in state X: too late");
        assert!(context.broken().message.contains("too late"));
        error(Code::Authentication, "wrong password (after 3ms)");
        let slow = || {
            std::thread::sleep(Duration::from_secs(5));
            Ok(())
        };
        let e = context.call(&Cancel::default(), slow).unwrap_err();
        assert!(e.message.contains("wrong password. Check user"), "{e}");
        let lost = || -> Result<()> { panic!("in the library") };
        let e = Context::default().call(&Cancel::default(), lost).err().map(|e| e.message);
        assert_eq!(e, Some("a call of the Kafka library failed".into()));
    }
}
