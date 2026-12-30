//! The conformance suite, against a server on this machine that has the tables.

#[path = "../../json/tests/common/mod.rs"]
mod json;

use elver_cloud::testing::{serve, Reply, Request};
use elver_sdk::protocol::ColumnType;
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::type_name;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

const PAGE: usize = 60;

struct Rest;

/// Lines of JSON, each with its id if the table has one that only grows.
#[derive(Default)]
struct Kept {
    table: Option<TableDef>,
    lines: Vec<(i64, String)>,
}

type Tables = Arc<Mutex<BTreeMap<String, Kept>>>;

struct Server {
    tables: Tables,
    url: String,
}

fn grows(table: &TableDef) -> bool {
    let first = &table.schema.fields[0];
    table.key == [first.name.clone()] && first.ty == ColumnType::Int64
}

fn line(table: &TableDef, row: &Row) -> (i64, String) {
    let id = if let Cell::Int(id) = row[0] { id } else { 0 };
    (id, elver_testkit::json::to_line(table, row))
}

/// `/tables/3?after=7&skip=60`, where 3 is the place of a table.
fn answer(tables: &Tables, request: &Request) -> Reply {
    let (path, query) = request.target.split_once('?').unwrap_or((&request.target, ""));
    let number = |name: &str| {
        let value = query.split('&').find_map(|p| p.strip_prefix(name)?.strip_prefix('='));
        value.and_then(|v| v.parse::<i64>().ok())
    };
    let tables = tables.lock().unwrap();
    let place = path.rsplit('/').next().and_then(|n| n.parse().ok());
    let Some(kept) = place.and_then(|n: usize| tables.values().nth(n)) else {
        return Reply::new(200, r#"{"rows": []}"#);
    };
    let after = number("after").unwrap_or(i64::MIN);
    let lines: Vec<_> =
        kept.lines.iter().filter(|(id, _)| after == i64::MIN || *id > after).collect();
    let skip = number("skip").unwrap_or(0) as usize;
    let page: Vec<_> = lines.iter().skip(skip).take(PAGE).map(|(_, l)| l.trim()).collect();
    Reply::new(200, format!("{{\"rows\": [{}]}}", page.join(",\n")))
}

impl Harness for Rest {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-rest"))
    }

    fn sandbox(&self, _: &Path) -> elver_sdk::Result<Box<dyn Sandbox>> {
        let tables = Tables::default();
        let seen = tables.clone();
        let url = serve(move |request| answer(&seen, &request));
        Ok(Box::new(Server { tables, url }))
    }
}

impl Sandbox for Server {
    fn source_settings(&self) -> Value {
        let mut streams =
            json!({"empty": {"path": "empty", "rows": "rows", "columns": [{"id": "bigint"}]}});
        for (i, (name, kept)) in self.tables.lock().unwrap().iter().enumerate() {
            let table = kept.table.as_ref().unwrap();
            let column = |f: &elver_sdk::protocol::Field| json!({&f.name: {"type": type_name(&f.ty), "at": &f.name}});
            let columns: Vec<_> = table.schema.fields.iter().map(column).collect();
            streams[name] = json!({
                "path": format!("/tables/{i}"), "rows": "rows", "columns": columns,
                "key": table.key, "pages": {"offset": {"param": "skip"}},
            });
            if grows(table) {
                streams[name]["since"] = json!({"field": table.key[0]});
                streams[name]["params"] = json!({"after": "{since}"});
            }
        }
        json!({"url": self.url, "allow_http": true, "streams": streams})
    }

    fn sink_settings(&self) -> Value {
        unreachable!("not a sink")
    }

    fn seed(&self, table: &TableDef, rows: &[Row]) -> elver_sdk::Result<()> {
        let lines = rows.iter().map(|r| line(table, r)).collect();
        let kept = Kept { table: Some(table.clone()), lines };
        self.tables.lock().unwrap().insert(table.name.clone(), kept);
        Ok(())
    }

    fn apply(&self, table: &TableDef, changes: &[Change]) -> elver_sdk::Result<()> {
        let mut tables = self.tables.lock().unwrap();
        let lines = &mut tables.get_mut(&table.name).unwrap().lines;
        for change in changes {
            let (old, new) = change.parts();
            if let Some(old) = old {
                let old = line(table, old).0;
                lines.retain(|(id, _)| *id != old);
            }
            lines.extend(new.map(|r| line(table, r)));
        }
        Ok(())
    }

    fn read_target(&self, _: &TableDef) -> elver_sdk::Result<Option<Vec<Row>>> {
        unreachable!("not a sink")
    }

    fn corrupt(&self, table: &TableDef) -> elver_sdk::Result<Staged> {
        let mut tables = self.tables.lock().unwrap();
        let row = format!("{{{:?}: \"twelve\"}}", table.schema.fields[0].name);
        tables.get_mut(&table.name).unwrap().lines.push((i64::MAX, row));
        Ok(Staged::Done)
    }

    fn lose_position(&self, _: &TableDef) -> elver_sdk::Result<Staged> {
        Ok(Staged::Impossible(
            "a position is a value in the rows, which no server can expire".into(),
        ))
    }
}

#[test]
fn conformance() {
    conformance::run(&Rest, &Options::default()).assert();
}
