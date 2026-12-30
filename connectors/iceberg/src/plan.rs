//! What a load needs a table to be.

use crate::config::By;
use crate::spec::{schema_error, PartField, Plain, Schema, Spec};
use crate::table::{part_types, Table};
use crate::transform::Transform;
use crate::types;
use elver_sdk::protocol::{Field, WriteMode};
use elver_sdk::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// The first id for a field that divides files.
const FIELDS: i32 = 1000;

/// How the table has to change, worked out once for a chunk: files have the ids of new columns,
/// and these must be the ones that the table gets.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// The table as it is. Everything here is about this one. `None` if there is none.
    pub old: Option<Old>,
    /// All columns after the commit, with an id for the schema.
    pub schema: Value,
    /// The schema is not in the table yet, or not the present one.
    pub add: bool,
    pub switch: bool,
    /// The highest id of a column.
    pub last: i32,
    pub spec: Spec,
    pub properties: BTreeMap<String, String>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Old {
    id: String,
    schema: i32,
    last: i32,
    spec: i32,
}

impl Old {
    pub fn new(table: &Table) -> Self {
        Self {
            id: table.id().into(),
            schema: table.meta.current_schema_id,
            last: table.meta.last_column_id,
            spec: table.meta.default_spec_id,
        }
    }
}

fn refuse(table: &Table, why: impl std::fmt::Display) -> Error {
    Error::config(format!("{}: {why}", table.files.folder().shown("")))
}

/// How a user would write it.
fn shown((transform, column): &By) -> String {
    match transform {
        Transform::Identity => column.clone(),
        Transform::Bucket(n) => format!("bucket({n}, {column})"),
        Transform::Truncate(n) => format!("truncate({n}, {column})"),
        other => format!("{}({column})", String::from(other.clone())),
    }
}

fn list(all: &[By]) -> String {
    all.iter().map(shown).collect::<Vec<_>>().join(", ")
}

/// How a new table is divided.
fn spec(by: &[By], columns: &[(String, i32, Plain)]) -> Result<Spec> {
    let mut fields: Vec<PartField> = vec![];
    for (id, one) in (FIELDS..).zip(by) {
        let (transform, name) = one;
        let Some((_, source_id, ty)) = columns.iter().find(|(n, ..)| n == name) else {
            return Err(Error::config(format!("partition_by names {name:?}, which is not loaded")));
        };
        if transform.result(*ty).is_none() {
            let why = format!("partition_by has {}, but the column is {ty}", shown(one));
            return Err(Error::config(why));
        }
        // Only a field that is the column itself can have its name.
        let mut called = format!("{name}{}", transform.suffix());
        let taken = |called: &String| {
            let column = columns.iter().any(|(n, ..)| n == called);
            fields.iter().any(|f| f.name == *called)
                || (column && *transform != Transform::Identity)
        };
        while taken(&called) && *transform != Transform::Identity {
            called.push('_');
        }
        if taken(&called) {
            return Err(Error::config(format!("partition_by names {name:?} twice")));
        }
        let (source_id, transform) = (*source_id, transform.clone());
        fields.push(PartField { source_id, field_id: id, name: called, transform });
    }
    Ok(Spec { spec_id: 0, fields })
}

fn column(id: i32, field: &Field, ty: Plain) -> Value {
    json!({"id": id, "name": field.name, "required": !field.nullable, "type": ty.to_string()})
}

impl Plan {
    /// `lane` has the columns of the load, with those that say what is a delete if they are kept.
    pub fn new(table: Option<&Table>, lane: &[Field], mode: WriteMode, by: &[By]) -> Result<Self> {
        let Some(table) = table else { return Self::create(lane, by) };
        suits(table, mode, lane)?;
        let mut json = table.schema.json.clone();
        let fields = json["fields"].as_array_mut().ok_or_else(|| schema_error("no columns"))?;
        let mut properties = BTreeMap::new();
        let mut last = table.meta.last_column_id;
        for (column, field) in table.schema.columns.iter().zip(fields.iter_mut()) {
            let load = lane.iter().find(|l| l.name == column.name);
            if column.required && load.is_none_or(|l| l.nullable) {
                if table.schema.identifiers.contains(&column.id) {
                    let why = format!(
                        "column {:?} is one of those that identify a row, which can have no \
                         null, and the load may have one",
                        column.name
                    );
                    return Err(schema_error(why));
                }
                field["required"] = false.into();
            }
            let Some(load) = load else { continue };
            let ty = types::widened(column, &table.meta, load).ok_or_else(|| {
                schema_error(format!(
                    "column {:?} is {} in the table, which cannot become wide enough for the \
                     {:?} of the load; load to a new table",
                    column.name, column.ty, load.ty
                ))
            })?;
            if column.plain() != Some(ty) {
                field["type"] = ty.to_string().into();
            }
        }
        for new in lane.iter().filter(|l| table.schema.index(&l.name).is_none()) {
            last += 1;
            let (ty, said) = types::to_iceberg(new, last)?;
            fields.push(column(last, &Field { nullable: true, ..new.clone() }, ty));
            properties.extend(said);
        }
        // The catalog knows columns it had before, and does not add them again.
        let same = |s: &Schema| {
            s.json["fields"] == json["fields"] && s.identifiers == table.schema.identifiers
        };
        let schemas = table.meta.schemas()?;
        let known = schemas.iter().find(|s| same(s)).map(|s| s.id);
        let next = schemas.iter().map(|s| s.id).max().map_or(0, |id| id + 1);
        let id = if json == table.schema.json { table.schema.id } else { known.unwrap_or(next) };
        json["schema-id"] = id.into();
        let now = table.meta.spec()?;
        let name = |f: &PartField| {
            let column = table.schema.columns.iter().find(|c| c.id == f.source_id);
            column.map_or(String::new(), |c| c.name.clone())
        };
        let used = now.fields.iter().filter(|f| f.transform != Transform::Void);
        let used: Vec<By> = used.map(|f| (f.transform.clone(), name(f))).collect();
        if !by.is_empty() && by != used {
            let why =
                format!("it is divided by [{}], and partition_by cannot change that", list(&used));
            return Err(refuse(table, why));
        }
        part_types(&table.meta, &schemas, &now).map_err(|e| refuse(table, e.message))?;
        let missing = used.iter().find(|(_, c)| lane.iter().all(|f| f.name != *c));
        if let (WriteMode::Merge, Some((_, column))) = (mode, missing) {
            let why = format!("it is divided by {column:?}, which the load does not have");
            return Err(refuse(table, why));
        }
        Ok(Self {
            old: Some(Old::new(table)),
            add: schemas.iter().all(|s| s.id != id),
            switch: id != table.schema.id,
            schema: json,
            last,
            spec: now,
            properties,
        })
    }

    fn create(lane: &[Field], by: &[By]) -> Result<Self> {
        let (mut fields, mut columns, mut properties) = (vec![], vec![], BTreeMap::new());
        for (id, field) in (1..).zip(lane) {
            let (ty, said) = types::to_iceberg(field, id)?;
            fields.push(column(id, field, ty));
            columns.push((field.name.clone(), id, ty));
            properties.extend(said);
        }
        Ok(Self {
            old: None,
            add: true,
            switch: true,
            schema: json!({"type": "struct", "schema-id": 0, "fields": fields}),
            last: lane.len() as i32,
            spec: spec(by, &columns)?,
            properties,
        })
    }
}

/// Refuses tables that a load would damage.
fn suits(table: &Table, mode: WriteMode, lane: &[Field]) -> Result<()> {
    let version = table.meta.format_version;
    if version == 1 {
        let why = "it has version 1 of the format, and Elver writes version 2 or later; ALTER \
                   TABLE ... SET TBLPROPERTIES ('format-version' = '2') in Spark changes that";
        return Err(refuse(table, why));
    }
    if version == 3 && mode == WriteMode::Merge {
        let why = "a merge marks replaced rows in files that version 3 of the format no longer \
                   allows, and Elver does not write deletion vectors; append, replace, or merge \
                   into a table of version 2";
        return Err(refuse(table, why));
    }
    let left = |name: &str| lane.iter().all(|l| l.name != name);
    if let Some(c) = table.schema.columns.iter().find(|c| c.defaults.write && left(&c.name)) {
        let why = format!(
            "column {:?} has a default, which Elver does not write, and the load does not have it",
            c.name
        );
        return Err(refuse(table, why));
    }
    crate::table::arrow(&table.schema.columns).map(drop)
}
