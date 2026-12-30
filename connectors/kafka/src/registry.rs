//! A schema registry as Confluent describes it: which columns a topic has, and what the number in
//! front of each value means.

use elver_avro::convert::{self, Columns};
use elver_avro::decode::{Compile, Node, Types};
use elver_files::input::bad;
use elver_files::typed::Nanoseconds;
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use elver_web::api::Api;
use elver_web::client::Client;
use elver_web::Url;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// What a timestamp in nanoseconds becomes: text, so that no digit is lost.
pub const NANOSECONDS: Nanoseconds = Nanoseconds::Text;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Language {
    Avro,
    Json,
}

impl Language {
    fn name(self) -> &'static str {
        match self {
            Self::Avro => "AVRO",
            Self::Json => "JSON",
        }
    }
}

#[derive(Deserialize)]
struct Answer {
    #[serde(rename = "schemaType")]
    language: Option<String>,
    schema: String,
    #[serde(default)]
    references: Vec<Value>,
}

/// How the values of one number were written.
pub enum Written {
    Json,
    /// A record.
    Avro(Columns),
    /// Something else, which only a key is.
    AvroValue(Types, Node),
}

pub struct Registry {
    client: Client,
    url: Url,
    known: Mutex<HashMap<u32, Arc<Written>>>,
}

impl Registry {
    pub fn new(config: &Value) -> Result<Option<Self>> {
        let text = |name: &str| config[name].as_str();
        let Some(url) = text("registry") else {
            return match text("registry_user").or(text("registry_password")) {
                Some(_) => Err(Error::config("registry_user and registry_password need registry")),
                None => Ok(None),
            };
        };
        let mut api = json!({
            "url": url,
            "streams": {},
            "allow_http": config["allow_http"].as_bool().unwrap_or(false),
        });
        match (text("registry_user"), text("registry_password")) {
            (Some(user), Some(password)) => {
                api["login"] = json!({"basic": {"user": user, "password": password}});
            }
            (None, None) => {}
            _ => {
                let why = "registry_user and registry_password must be set together";
                return Err(Error::config(why));
            }
        }
        // The error could quote a password.
        let api: Api = serde_json::from_value(api)
            .map_err(|_| Error::config("the settings of the registry cannot be understood"))?;
        let client = Client::new(&api, url).map_err(|e| e.context("registry"))?;
        let mut url = Url::parse(url).map_err(|_| Error::config("registry must be an address"))?;
        let path = url.path().trim_end_matches('/').to_owned();
        url.set_path(&path);
        Ok(Some(Self { client, url, known: Mutex::default() }))
    }

    fn ask(&self, path: &[&str], cancel: &Cancel) -> Result<Answer> {
        let mut url = self.url.clone();
        if let Ok(mut parts) = url.path_segments_mut() {
            parts.pop_if_empty().extend(path);
        }
        let answer = self.client.get(&url, cancel).map_err(|e| e.context("schema registry"))?;
        let answer: Answer = serde_json::from_slice(&answer.body).map_err(|_| {
            Error::fatal("the schema registry answered something else than a schema")
        })?;
        if !answer.references.is_empty() {
            let why = "a schema in the registry refers to other schemas, which Elver does not \
                       follow; register one that holds all its types itself";
            return Err(Error::new(ErrorClass::Schema, why));
        }
        Ok(answer)
    }

    /// The columns of the newest schema for the values of a topic.
    pub fn columns(&self, topic: &str, wants: Language, cancel: &Cancel) -> Result<Vec<Field>> {
        let subject = format!("{topic}-value");
        let answer = self.ask(&["subjects", &subject, "versions", "latest"], cancel)?;
        let language = answer.language.as_deref().unwrap_or("AVRO");
        if language != wants.name() {
            let set = match language {
                "AVRO" => "set value: avro",
                "JSON" => "set value: json_schema",
                _ => "Elver reads Avro and JSON Schema from a registry",
            };
            let why = format!("the registry has a schema in {language} for {subject:?}; {set}");
            return Err(Error::config(why));
        }
        match wants {
            Language::Avro => Ok(convert::columns(&answer.schema, NANOSECONDS)?.fields),
            Language::Json => json_columns(&answer.schema),
        }
        .map_err(|e| e.context(format!("the schema of {subject:?}")))
    }

    /// Takes the number from the front of what was written with a schema.
    pub fn split(bytes: &[u8]) -> Option<(u32, &[u8])> {
        let (head, rest) = bytes.split_first_chunk::<5>()?;
        let [0, id @ ..] = *head else { return None };
        Some((u32::from_be_bytes(id), rest))
    }

    pub fn written(&self, id: u32, cancel: &Cancel) -> Result<Arc<Written>> {
        // Held while asking, so that lanes do not all ask for the same.
        let mut known = self.known.lock().unwrap();
        if let Some(written) = known.get(&id) {
            return Ok(written.clone());
        }
        let answer = self.ask(&["schemas", "ids", &id.to_string()], cancel)?;
        let written = match answer.language.as_deref().unwrap_or("AVRO") {
            "AVRO" => avro(&answer.schema).map_err(|e| e.context(format!("schema {id}")))?,
            "JSON" => Written::Json,
            other => {
                let why = format!("schema {id} of the registry is in {other}, which is not read");
                return Err(Error::config(why));
            }
        };
        let written = Arc::new(written);
        known.insert(id, written.clone());
        Ok(written)
    }
}

fn avro(text: &str) -> Result<Written> {
    let schema = elver_avro::Schema::parse_str(text)
        .map_err(|e| bad(format!("the schema cannot be read: {e}")))?;
    if matches!(schema, elver_avro::Schema::Record(_)) {
        return Ok(Written::Avro(convert::columns(text, NANOSECONDS)?));
    }
    let mut compile = Compile::default();
    let node = compile.node(&schema, None);
    Ok(Written::AvroValue(compile.types, node))
}

/// The columns that a JSON Schema of an object describes.
fn json_columns(text: &str) -> Result<Vec<Field>> {
    let schema: Value =
        serde_json::from_str(text).map_err(|_| bad("the JSON Schema is not valid JSON"))?;
    let Some(properties) = schema["properties"].as_object().filter(|p| !p.is_empty()) else {
        let why = "the JSON Schema has no properties, so there are no columns; use value: json, \
                   which works them out from the rows";
        return Err(Error::new(ErrorClass::Schema, why));
    };
    Ok(properties.iter().map(|(name, of)| Field::new(name, json_type(of), true)).collect())
}

fn json_type(schema: &Value) -> ColumnType {
    use ColumnType::*;
    for choice in ["oneOf", "anyOf"] {
        if let Some(all) = schema[choice].as_array() {
            let rest: Vec<_> = all.iter().filter(|s| s["type"] != "null").collect();
            return if let [one] = rest[..] { json_type(one) } else { Json };
        }
    }
    let types: Vec<&str> = match &schema["type"] {
        Value::String(one) => vec![one],
        Value::Array(all) => all.iter().filter_map(Value::as_str).collect(),
        _ => return Json,
    };
    let rest: Vec<_> = types.into_iter().filter(|t| *t != "null").collect();
    match (&rest[..], schema["format"].as_str()) {
        (["string"], Some("date")) => Date,
        (["string"], Some("date-time")) => Timestamp { utc: true },
        (["string"], Some("uuid")) => Uuid,
        (["string"], _) => Text,
        (["integer"], _) => Int64,
        (["number"], _) => Float64,
        (["boolean"], _) => Bool,
        _ => Json,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_schemas_make_columns() {
        use ColumnType::*;
        let schema = json!({"type": "object", "properties": {
            "a": {"type": "integer"},
            "b": {"type": ["null", "number"]},
            "c": {"oneOf": [{"type": "null"}, {"type": "string", "format": "date-time"}]},
            "d": {"type": "string", "format": "date"},
            "e": {"type": "string", "format": "uuid"},
            "f": {"type": "boolean"},
            "g": {"type": "array", "items": {"type": "string"}},
            "h": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
            "i": {"enum": [1, 2]},
            "j": {"type": "string", "format": "email"},
        }});
        let fields = json_columns(&schema.to_string()).unwrap();
        let types: Vec<_> = fields.into_iter().map(|f| f.ty).collect();
        let utc = Timestamp { utc: true };
        assert_eq!(types, [Int64, Float64, utc, Date, Uuid, Bool, Json, Json, Json, Text]);
        assert!(json_columns("{}").unwrap_err().message.contains("value: json"));
        assert!(json_columns("{").is_err());
    }

    #[test]
    fn the_number_is_in_front() {
        assert_eq!(Registry::split(&[0, 0, 0, 1, 2, 9]), Some((258, &[9][..])));
        assert_eq!(Registry::split(&[1, 0, 0, 1, 2, 9]), None);
        assert_eq!(Registry::split(&[0, 0]), None);
    }

    #[test]
    fn logins_need_a_registry() {
        let read = |v: Value| Registry::new(&v).map(|r| r.is_some());
        assert!(!read(json!({})).unwrap());
        assert!(read(json!({"registry_user": "a"})).is_err());
        assert!(read(json!({"registry": "https://r", "registry_user": "a"})).is_err());
        assert!(read(json!({"registry": "http://r"})).unwrap_err().message.contains("allow_http"));
        assert!(read(json!({"registry": "https://r/x/"})).unwrap());
    }
}
