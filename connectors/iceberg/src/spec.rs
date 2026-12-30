//! What the metadata of a table says: its columns, how its files are divided, and its snapshots.

use crate::transform::Transform;
use elver_sdk::arrow::datatypes::{DataType, Field, TimeUnit};
use elver_sdk::{Error, ErrorClass, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Where Arrow keeps the id of a column of a Parquet file.
pub const ID: &str = "PARQUET:field_id";

fn damaged(what: &str) -> Error {
    Error::fatal(format!("the metadata of the table is damaged: {what}"))
}

/// The type of a column that is not nested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plain {
    Bool,
    Int,
    Long,
    Float,
    Double,
    Decimal(u8, i8),
    Date,
    Time,
    Timestamp { utc: bool, nanos: bool },
    Text,
    Uuid,
    Fixed(i32),
    Binary,
}

impl Plain {
    fn parse(text: &str) -> Option<Self> {
        let inside = |name: &str| text.strip_prefix(name)?.trim().strip_suffix([')', ']']);
        Some(match text {
            "boolean" => Self::Bool,
            "int" => Self::Int,
            "long" => Self::Long,
            "float" => Self::Float,
            "double" => Self::Double,
            "date" => Self::Date,
            "time" => Self::Time,
            "timestamp" => Self::Timestamp { utc: false, nanos: false },
            "timestamptz" => Self::Timestamp { utc: true, nanos: false },
            "timestamp_ns" => Self::Timestamp { utc: false, nanos: true },
            "timestamptz_ns" => Self::Timestamp { utc: true, nanos: true },
            "string" => Self::Text,
            "uuid" => Self::Uuid,
            "binary" => Self::Binary,
            _ if text.starts_with("decimal(") => {
                let (p, s) = inside("decimal(")?.split_once(',')?;
                Self::Decimal(p.trim().parse().ok()?, s.trim().parse().ok()?)
            }
            _ => Self::Fixed(inside("fixed[")?.parse().ok()?),
        })
    }

    pub fn arrow(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Int => DataType::Int32,
            Self::Long => DataType::Int64,
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Decimal(p, s) => DataType::Decimal128(p, s),
            Self::Date => DataType::Date32,
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::Timestamp { utc, nanos } => {
                let unit = if nanos { TimeUnit::Nanosecond } else { TimeUnit::Microsecond };
                DataType::Timestamp(unit, utc.then(|| "UTC".into()))
            }
            Self::Text => DataType::Utf8,
            Self::Uuid => DataType::FixedSizeBinary(16),
            Self::Fixed(n) => DataType::FixedSizeBinary(n),
            Self::Binary => DataType::Binary,
        }
    }
}

impl std::fmt::Display for Plain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Bool => "boolean",
            Self::Int => "int",
            Self::Long => "long",
            Self::Float => "float",
            Self::Double => "double",
            Self::Decimal(p, s) => return write!(f, "decimal({p}, {s})"),
            Self::Date => "date",
            Self::Time => "time",
            Self::Timestamp { utc: false, nanos: false } => "timestamp",
            Self::Timestamp { utc: true, nanos: false } => "timestamptz",
            Self::Timestamp { utc: false, nanos: true } => "timestamp_ns",
            Self::Timestamp { utc: true, nanos: true } => "timestamptz_ns",
            Self::Text => "string",
            Self::Uuid => "uuid",
            Self::Fixed(n) => return write!(f, "fixed[{n}]"),
            Self::Binary => "binary",
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Type {
    Plain(Plain),
    Struct(Vec<Column>),
    List(Box<Column>),
    Map(Box<Column>, Box<Column>),
    /// One that Elver does not know.
    Other(String),
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Defaults {
    pub read: bool,
    pub write: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub id: i32,
    pub name: String,
    pub required: bool,
    pub ty: Type,
    /// The metadata has a value for rows of older files, or for writers that have none.
    pub defaults: Defaults,
}

impl Column {
    fn new(json: &Value) -> Result<Self> {
        let text = || damaged("a column without a name, an id or a type");
        let default = |name: &str| json.get(name).is_some_and(|v| !v.is_null());
        Ok(Self {
            id: id(json, "id").ok_or_else(text)?,
            name: json["name"].as_str().ok_or_else(text)?.into(),
            required: json["required"].as_bool().unwrap_or(false),
            ty: Type::new(&json["type"])?,
            defaults: Defaults {
                read: default("initial-default"),
                write: default("write-default"),
            },
        })
    }

    /// The column as Arrow has it, with its id. `None` for a type that Elver does not know.
    pub fn arrow(&self) -> Option<Field> {
        let ty = match &self.ty {
            Type::Plain(ty) => ty.arrow(),
            Type::Struct(columns) => {
                let fields = columns.iter().map(Self::arrow).collect::<Option<Vec<_>>>()?;
                DataType::Struct(fields.into())
            }
            Type::List(element) => DataType::List(Arc::new(element.arrow()?)),
            Type::Map(key, value) => {
                let pair = vec![key.arrow()?, value.arrow()?];
                let pair = Field::new("key_value", DataType::Struct(pair.into()), false);
                DataType::Map(Arc::new(pair), false)
            }
            Type::Other(_) => return None,
        };
        let mut metadata = HashMap::from([(ID.to_string(), self.id.to_string())]);
        if self.ty == Type::Plain(Plain::Uuid) {
            metadata.insert("ARROW:extension:name".into(), "arrow.uuid".into());
        }
        Some(Field::new(&self.name, ty, !self.required).with_metadata(metadata))
    }

    pub fn plain(&self) -> Option<Plain> {
        match self.ty {
            Type::Plain(ty) => Some(ty),
            _ => None,
        }
    }
}

fn id(json: &Value, name: &str) -> Option<i32> {
    json[name].as_i64()?.try_into().ok()
}

impl Type {
    fn new(json: &Value) -> Result<Self> {
        if let Some(text) = json.as_str() {
            let plain = Plain::parse(text).map(Self::Plain);
            return Ok(plain.unwrap_or_else(|| Self::Other(text.into())));
        }
        let part = |name: &str, key: &str, required| -> Result<Box<Column>> {
            Ok(Box::new(Column {
                id: id(json, &format!("{key}-id"))
                    .ok_or_else(|| damaged("a type without an id"))?,
                name: name.into(),
                required,
                ty: Self::new(&json[key])?,
                defaults: Defaults::default(),
            }))
        };
        let must = |key: &str| json[format!("{key}-required")].as_bool().unwrap_or(false);
        Ok(match json["type"].as_str() {
            Some("struct") => Self::Struct(columns(json)?),
            Some("list") => Self::List(part("element", "element", must("element"))?),
            Some("map") => {
                Self::Map(part("key", "key", true)?, part("value", "value", must("value"))?)
            }
            _ => Self::Other(json.to_string()),
        })
    }
}

impl std::fmt::Display for Type {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain(ty) => ty.fmt(f),
            Self::Struct(_) => f.write_str("struct"),
            Self::List(_) => f.write_str("list"),
            Self::Map(..) => f.write_str("map"),
            Self::Other(text) => f.write_str(text),
        }
    }
}

fn columns(json: &Value) -> Result<Vec<Column>> {
    let fields = json["fields"].as_array().ok_or_else(|| damaged("a schema without fields"))?;
    fields.iter().map(Column::new).collect()
}

/// The columns of a table, as they were at some time.
#[derive(Debug, Clone)]
pub struct Schema {
    pub id: i32,
    pub columns: Vec<Column>,
    /// Those that identify a row.
    pub identifiers: Vec<i32>,
    /// All of it, also what is not known here.
    pub json: Value,
}

impl TryFrom<Value> for Schema {
    type Error = Error;

    fn try_from(json: Value) -> Result<Self> {
        let ids = json["identifier-field-ids"].as_array().into_iter().flatten();
        Ok(Self {
            id: id(&json, "schema-id").unwrap_or(0),
            columns: columns(&json)?,
            identifiers: ids.filter_map(|v| v.as_i64()?.try_into().ok()).collect(),
            json,
        })
    }
}

impl Schema {
    pub fn index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }
}

/// How files are divided.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Spec {
    #[serde(default)]
    pub spec_id: i32,
    pub fields: Vec<PartField>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PartField {
    pub source_id: i32,
    #[serde(default)]
    pub field_id: i32,
    pub name: String,
    pub transform: Transform,
}

impl Spec {
    /// All rows belong together.
    pub fn is_whole(&self) -> bool {
        self.fields.iter().all(|f| f.transform == Transform::Void)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Snapshot {
    pub snapshot_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<i64>,
    #[serde(default)]
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    #[serde(default)]
    pub manifest_list: Option<String>,
    #[serde(default)]
    pub summary: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_row_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_rows: Option<i64>,
}

impl Snapshot {
    pub fn count(&self, what: &str) -> Option<i64> {
        self.summary.get(what)?.parse().ok()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Metadata {
    pub format_version: u8,
    #[serde(default)]
    pub table_uuid: Option<String>,
    pub location: String,
    #[serde(default)]
    pub last_sequence_number: i64,
    #[serde(default)]
    pub last_updated_ms: i64,
    pub last_column_id: i32,
    #[serde(default)]
    schemas: Vec<Value>,
    #[serde(default)]
    pub current_schema_id: i32,
    /// Of the first version of the format.
    #[serde(default)]
    schema: Option<Value>,
    #[serde(default)]
    pub partition_specs: Vec<Spec>,
    #[serde(default)]
    pub default_spec_id: i32,
    #[serde(default)]
    partition_spec: Option<Vec<PartField>>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub snapshots: Vec<Snapshot>,
    #[serde(default)]
    pub refs: BTreeMap<String, Map<String, Value>>,
    #[serde(default)]
    pub next_row_id: i64,
    #[serde(default)]
    pub encryption_keys: Vec<Value>,
}

impl Metadata {
    pub fn schemas(&self) -> Result<Vec<Schema>> {
        let old = self.schema.iter().filter(|_| self.schemas.is_empty());
        self.schemas.iter().chain(old).map(|s| s.clone().try_into()).collect()
    }

    /// The present columns.
    pub fn columns(&self) -> Result<Schema> {
        let all = self.schemas()?;
        let one = all.len() == 1 && self.schemas.is_empty();
        let mut all = all.into_iter();
        let found = all.find(|s| one || s.id == self.current_schema_id);
        found.ok_or_else(|| damaged("the current schema is missing"))
    }

    /// How new files are divided.
    pub fn spec(&self) -> Result<Spec> {
        self.spec_of(self.default_spec_id).ok_or_else(|| damaged("the partition spec is missing"))
    }

    pub fn spec_of(&self, id: i32) -> Option<Spec> {
        match (&self.partition_specs[..], &self.partition_spec) {
            ([], Some(fields)) => Some(Spec { spec_id: 0, fields: fields.clone() }),
            (all, _) => all.iter().find(|s| s.spec_id == id).cloned(),
        }
    }

    pub fn snapshot(&self, id: i64) -> Option<&Snapshot> {
        self.snapshots.iter().find(|s| s.snapshot_id == id)
    }

    /// The present one. There is none before the first row.
    pub fn current(&self) -> Result<Option<&Snapshot>> {
        match self.current_snapshot_id.filter(|id| *id != -1) {
            None => Ok(None),
            Some(id) => self.snapshot(id).map(Some).ok_or_else(|| damaged("a snapshot is missing")),
        }
    }
}

/// The ids of columns in files that do not have them, by name.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Mapped {
    field_id: Option<i32>,
    names: Vec<String>,
    #[serde(default)]
    pub fields: Vec<Mapped>,
}

impl Mapped {
    pub fn find<'a>(all: &'a [Self], name: &str) -> Option<(i32, &'a [Self])> {
        let found = all.iter().find(|m| m.names.iter().any(|n| n == name))?;
        Some((found.field_id?, &found.fields))
    }
}

pub fn schema_error(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::Schema, why.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn types_are_read_and_written() {
        for text in [
            "boolean",
            "int",
            "long",
            "float",
            "double",
            "date",
            "time",
            "timestamp",
            "timestamptz",
            "timestamp_ns",
            "timestamptz_ns",
            "string",
            "uuid",
            "binary",
            "fixed[7]",
            "decimal(12, 3)",
        ] {
            assert_eq!(Plain::parse(text).unwrap().to_string(), text);
        }
        assert_eq!(Plain::parse("decimal(9,2)"), Some(Plain::Decimal(9, 2)));
        for text in ["variant", "geometry(EPSG:4326)", "fixed[x]", "decimal(4)", "unknown"] {
            let column = json!({"id": 1, "name": "a", "required": false, "type": text});
            let column = Column::new(&column).unwrap();
            assert_eq!(column.ty, Type::Other(text.into()));
            assert!(column.arrow().is_none());
        }
        let nested = json!({"id": 1, "name": "a", "type": {"type": "map",
            "key-id": 2, "key": "string", "value-id": 3, "value-required": true, "value": {
                "type": "list", "element-id": 4, "element": {
                    "type": "struct", "fields": [{"id": 5, "name": "x", "type": "int"}]}}}});
        let column = Column::new(&nested).unwrap();
        assert_eq!(column.ty.to_string(), "map");
        let DataType::Map(pair, _) = column.arrow().unwrap().data_type().clone() else { panic!() };
        let DataType::Struct(pair) = pair.data_type() else { panic!() };
        assert_eq!((pair[1].metadata()[ID].as_str(), pair[1].is_nullable()), ("3", false));
        assert!(Column::new(&json!({"name": "a", "type": "int"})).is_err());
    }

    #[test]
    fn the_first_version_has_one_schema() {
        let old: Metadata = serde_json::from_value(json!({
            "format-version": 1, "location": "s3://a/b", "last-column-id": 1,
            "schema": {"type": "struct", "fields": [{"id": 1, "name": "a", "type": "int"}]},
            "partition-spec": [{"source-id": 1, "field-id": 1000, "name": "a",
                                "transform": "identity"}],
            "current-snapshot-id": -1,
        }))
        .unwrap();
        assert_eq!(old.columns().unwrap().columns[0].name, "a");
        assert_eq!(old.spec().unwrap().fields[0].transform, Transform::Identity);
        assert!(old.current().unwrap().is_none());
    }
}
