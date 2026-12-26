use crate::{Error, ErrorClass, Result};
use serde::{Deserialize, Serialize};

/// The closed set of column types that may cross a lane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ColumnType {
    Bool,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal {
        precision: u8,
        scale: i8,
    },
    /// Exact decimal text, for numbers with no declared or representable precision. A source that has
    /// them may also send `NaN`, `Infinity` and `-Infinity`; a sink that cannot hold one refuses it.
    NumericText,
    Text,
    Binary,
    Date,
    /// Time of day in microseconds.
    Time,
    /// Microseconds. `utc: false` is a wall-clock time with no zone.
    Timestamp {
        utc: bool,
    },
    Uuid,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: ColumnType,
    pub nullable: bool,
}

impl Field {
    pub fn new(name: impl Into<String>, ty: ColumnType, nullable: bool) -> Self {
        Self { name: name.into(), ty, nullable }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub fields: Vec<Field>,
}

/// Change lanes only. True if the row was deleted; then only key columns are meaningful.
pub const DELETED: &str = "_elver_deleted";
/// Change lanes only. Orders changes across all lanes of a stream: for each key the highest wins.
pub const SEQUENCE: &str = "_elver_seq";
const RESERVED: &str = "_elver_";

/// The exact columns that cross a lane. Both sides derive them with this function.
pub fn lane_schema(schema: &Schema, key: &[String], changes: bool) -> Result<Schema> {
    let bad = |why: String| Err(Error::new(ErrorClass::Schema, why));
    let mut seen = std::collections::HashSet::new();
    for f in &schema.fields {
        if f.name.starts_with(RESERVED) {
            return bad(format!(
                "column {:?}: names starting with {RESERVED} are reserved",
                f.name
            ));
        }
        if !seen.insert(&f.name) {
            return bad(format!("column {:?} appears twice", f.name));
        }
    }
    if let Some(k) = key.iter().find(|k| !seen.contains(k)) {
        return bad(format!("key column {k:?} does not exist"));
    }
    if !changes {
        return Ok(schema.clone());
    }
    if key.is_empty() {
        return bad("a stream of changes needs a key".into());
    }
    // A deleted row carries its key and nothing else.
    let field = |f: &Field| Field { nullable: !key.contains(&f.name), ..f.clone() };
    let mut fields: Vec<_> = schema.fields.iter().map(field).collect();
    fields.push(Field::new(DELETED, ColumnType::Bool, false));
    fields.push(Field::new(SEQUENCE, ColumnType::Int64, false));
    Ok(Schema { fields })
}

/// A change to an existing target that cannot lose data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "change", rename_all = "snake_case")]
pub enum SchemaChange {
    /// Always nullable, because existing rows have no value for it.
    AddColumn {
        field: Field,
    },
    Widen {
        column: String,
        to: ColumnType,
    },
    AllowNull {
        column: String,
    },
}

impl ColumnType {
    /// The type a user means by `name`, in any setting of any connector.
    pub fn parse(name: &str) -> Result<Self> {
        use ColumnType::*;
        let lower = name.trim().to_ascii_lowercase();
        if let Some(args) = lower.strip_prefix("decimal(").and_then(|a| a.strip_suffix(')')) {
            let (p, s) = args.split_once(',').unwrap_or((args, "0"));
            return match (p.trim().parse(), s.trim().parse()) {
                (Ok(precision @ 1..=38), Ok(scale @ -38..=38)) if scale <= precision as i8 => {
                    Ok(Decimal { precision, scale })
                }
                _ => Err(Error::config(
                    "write decimal(12,2): up to 38 digits, 2 of them after the point",
                )),
            };
        }
        Ok(match lower.as_str() {
            "bool" | "boolean" => Bool,
            "int16" | "smallint" => Int16,
            "int32" | "int" | "integer" => Int32,
            "int64" | "bigint" => Int64,
            "float32" | "real" => Float32,
            "float64" | "double" | "float" => Float64,
            "numeric" | "decimal" => NumericText,
            "text" | "string" | "varchar" => Text,
            "binary" => Binary,
            "date" => Date,
            "time" => Time,
            "timestamp" => Timestamp { utc: false },
            "timestamptz" => Timestamp { utc: true },
            "uuid" => Uuid,
            "json" => Json,
            _ => {
                return Err(Error::config(
                    "the types are text, bool, smallint, int, bigint, real, double, \
                     decimal(12,2), numeric, date, time, timestamp, timestamptz, uuid, json and \
                     binary",
                ))
            }
        })
    }

    /// Can every value of `other` be stored as `self` exactly?
    pub fn holds(&self, other: &Self) -> bool {
        use ColumnType::*;
        match (self, other) {
            (a, b) if a == b => true,
            (Int32 | Int64, Int16) | (Int64, Int32) | (Float64, Float32) => true,
            (Decimal { precision: p, scale: s }, Decimal { precision: q, scale: t }) => {
                s >= t && i16::from(*p) - i16::from(*s) >= i16::from(*q) - i16::from(*t)
            }
            (NumericText, Decimal { .. } | Int16 | Int32 | Int64) => true,
            _ => false,
        }
    }
}

impl Schema {
    /// What `target` needs before rows of this schema fit. Fails if only a lossy change would do.
    /// Columns that only the target has stay: null in new rows, untouched in rows a merge updates.
    /// They may be the user's own.
    pub fn changes_for(&self, target: &Schema) -> Result<Vec<SchemaChange>> {
        let mut out = vec![];
        for f in &self.fields {
            let Some(t) = target.fields.iter().find(|t| t.name == f.name) else {
                out.push(SchemaChange::AddColumn { field: Field { nullable: true, ..f.clone() } });
                continue;
            };
            if !t.ty.holds(&f.ty) {
                if !f.ty.holds(&t.ty) {
                    let why = format!("column {:?}: {:?} does not fit {:?}", f.name, f.ty, t.ty);
                    return Err(Error::new(ErrorClass::Schema, why));
                }
                out.push(SchemaChange::Widen { column: f.name.clone(), to: f.ty.clone() });
            }
            if f.nullable && !t.nullable {
                out.push(SchemaChange::AllowNull { column: f.name.clone() });
            }
        }
        for t in target.fields.iter().filter(|t| !t.nullable) {
            if self.fields.iter().all(|f| f.name != t.name) {
                out.push(SchemaChange::AllowNull { column: t.name.clone() });
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ColumnType::*;

    fn schema(fields: &[(&str, ColumnType, bool)]) -> Schema {
        Schema { fields: fields.iter().map(|(n, t, o)| Field::new(*n, t.clone(), *o)).collect() }
    }

    #[test]
    fn schema_changes_are_safe_or_refused() {
        let target = schema(&[("id", Int32, false), ("gone", Text, false), ("big", Int64, true)]);
        let source = schema(&[("id", Int64, true), ("big", Int16, true), ("new", Text, false)]);
        let null = |c: &str| SchemaChange::AllowNull { column: c.into() };
        assert_eq!(
            source.changes_for(&target).unwrap(),
            [
                SchemaChange::Widen { column: "id".into(), to: Int64 },
                null("id"),
                SchemaChange::AddColumn { field: Field::new("new", Text, true) },
                null("gone"),
            ]
        );
        assert!(schema(&[("id", Text, false)]).changes_for(&target).is_err());
    }

    #[test]
    fn decimals_only_widen_when_no_digit_can_be_lost() {
        let d = |precision, scale| Decimal { precision, scale };
        assert!(d(12, 2).holds(&d(10, 2)));
        assert!(d(12, 4).holds(&d(10, 2)));
        assert!(!d(10, 4).holds(&d(10, 2)), "loses two whole digits");
        assert!(!d(12, 1).holds(&d(10, 2)), "loses a decimal place");
    }

    #[test]
    fn types_have_the_names_people_know() {
        let ty = |name| ColumnType::parse(name).unwrap();
        for (names, expected) in [
            (["bigint", " INT64 "], Int64),
            (["varchar", "text"], Text),
            (["Decimal( 12 , 2 )", "decimal(12,2)"], Decimal { precision: 12, scale: 2 }),
            (["decimal(5)", "decimal(5,0)"], Decimal { precision: 5, scale: 0 }),
            (["decimal(5,-2)", "decimal(5, -2)"], Decimal { precision: 5, scale: -2 }),
            (["numeric", "decimal"], NumericText),
        ] {
            assert_eq!(names.map(ty), [expected.clone(), expected]);
        }
        for wrong in ["decimal(39,2)", "decimal(2,3)", "decimal(4)x", "number", ""] {
            assert_eq!(ColumnType::parse(wrong).unwrap_err().class, ErrorClass::Config, "{wrong}");
        }
    }

    #[test]
    fn change_lanes_let_deletes_carry_only_a_key() {
        let s = schema(&[("id", Int64, false), ("v", Text, false)]);
        let lane = lane_schema(&s, &["id".into()], true).unwrap();
        let nullable: Vec<_> = lane.fields.iter().map(|f| (&*f.name, f.nullable)).collect();
        assert_eq!(nullable, [("id", false), ("v", true), (DELETED, false), (SEQUENCE, false)]);
        assert!(lane_schema(&s, &[], true).is_err());
        assert!(lane_schema(&s, &["nope".into()], false).is_err());
        assert!(lane_schema(&schema(&[(SEQUENCE, Int64, false)]), &[], false).is_err());
    }
}
