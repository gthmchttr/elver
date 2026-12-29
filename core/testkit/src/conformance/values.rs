//! The data: every type, with the values that systems tend to get wrong, and comparisons.

use super::{ensure, Ctx};
use crate::data::{Cell, Row, TableDef};
use elver_protocol::{ColumnType as T, Result, Role, Schema};

pub const TYPES: [(&str, T); 17] = [
    ("bool", T::Bool),
    ("i16", T::Int16),
    ("i32", T::Int32),
    ("i64", T::Int64),
    ("f32", T::Float32),
    ("f64", T::Float64),
    ("dec", T::Decimal { precision: 38, scale: 9 }),
    ("whole", T::Decimal { precision: 38, scale: 0 }),
    ("numeric", T::NumericText),
    // Reserved words, spaces and quotes in names must survive too.
    ("order", T::Text),
    ("Bin \"ary\"", T::Binary),
    ("da te", T::Date),
    ("time", T::Time),
    ("ts", T::Timestamp { utc: false }),
    ("tsz", T::Timestamp { utc: true }),
    ("uuid", T::Uuid),
    ("jsön", T::Json),
];

const DAY: i64 = 86_400_000_000;

/// Null first, then ordinary and extreme values.
pub fn awkward(ty: &T) -> Vec<Cell> {
    let ints = |v: &[i64]| v.iter().map(|v| Cell::Int(*v)).collect::<Vec<_>>();
    let texts = |v: &[&str]| v.iter().map(|v| Cell::text(*v)).collect::<Vec<_>>();
    let nines = 10i128.pow(38) - 1;
    let values = match ty {
        T::Bool => vec![Cell::Bool(true), Cell::Bool(false)],
        T::Int16 => ints(&[i16::MIN.into(), i16::MAX.into(), 0, -1]),
        T::Int32 => ints(&[i32::MIN.into(), i32::MAX.into(), 0, -1]),
        T::Int64 => ints(&[i64::MIN, i64::MAX, 0, -1]),
        T::Float32 => [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            0.0,
            f32::MAX.into(),
            f32::MIN.into(),
            f32::MIN_POSITIVE.into(),
            0.1f32.into(),
        ]
        .map(Cell::float)
        .to_vec(),
        T::Float64 => [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            0.0,
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            0.1,
            -1.0 / 3.0,
        ]
        .map(Cell::float)
        .to_vec(),
        T::Decimal { scale: 0, .. } => [nines, -nines, 0, 1].map(Cell::decimal).to_vec(),
        T::Decimal { .. } => [nines, -nines, 0, 1, -1_000_000_000].map(Cell::decimal).to_vec(),
        T::NumericText => {
            texts(&["1234567890123456789012345678901234567890.000000000000000000001", "-0.5", "0"])
        }
        T::Text => texts(&[
            "",
            "plain",
            "\"double\" and 'single'",
            "line\nbreak\r\nand\ttab",
            "comma, semi; pipe|",
            "back\\slash \\N \\n",
            "NULL",
            "null",
            "  padded  ",
            "héllo 中文 🎉 e\u{301}",
            "\u{feff}byte order mark",
            "nul\0inside",
            "'; DROP TABLE t; --",
        ]),
        T::Binary => vec![
            Cell::Bytes(vec![]),
            Cell::Bytes(vec![0]),
            Cell::Bytes((0..=255).collect()),
            Cell::Bytes(b"\\x00\n\"".to_vec()),
        ],
        // 1970-01-01, the days either side, 1900, year 1 and year 9999.
        T::Date => ints(&[0, -1, -25_567, -719_162, 2_932_896]),
        T::Time => ints(&[0, 1, DAY - 1]),
        T::Timestamp { .. } => {
            ints(&[0, -1, -2_208_988_800_000_000, -62_135_596_800_000_000, 253_402_300_799_999_999])
        }
        T::Uuid => vec![
            Cell::Bytes(vec![0; 16]),
            Cell::Bytes(vec![255; 16]),
            Cell::Bytes((1..=16).collect()),
        ],
        T::Json => texts(&[
            r#"{"a":"x\"y\n","n":null,"u":"é中"}"#,
            "[]",
            "{}",
            "null",
            r#"[1,-2.5,"s",true]"#,
        ]),
    };
    std::iter::once(Cell::Null).chain(values).collect()
}

/// A keyed table with one column per type, and enough rows that every value appears. Values the
/// system cannot hold are replaced by null and returned separately, with the reason.
pub fn every_type(ctx: &Ctx, role: Role, name: &str) -> (TableDef, Vec<Row>, Vec<(T, Cell)>) {
    let mut columns = vec![("id", T::Int64)];
    columns.extend(TYPES);
    let table = TableDef::new(name, &columns, &["id"]);
    let mut excluded = vec![];
    let mut values = vec![];
    for (column, ty) in TYPES {
        let mut mine = awkward(&ty);
        mine.retain(|v| match ctx.harness.cannot_hold(role, &ty, v) {
            None => true,
            Some(why) => {
                ctx.note(format!("{role:?} cannot hold {v:?} in column {column:?}: {why}"));
                excluded.push((ty.clone(), v.clone()));
                false
            }
        });
        values.push(mine);
    }
    let rows = values.iter().map(Vec::len).max().unwrap_or(0);
    let row = |i: usize| {
        let mut row = vec![Cell::Int(i as i64)];
        row.extend(values.iter().map(|v| v.get(i % v.len().max(1)).cloned().unwrap_or(Cell::Null)));
        row
    };
    (table, (0..rows).map(row).collect(), excluded)
}

/// Why the harness says this table cannot be held, if it does. A system with a limit on the
/// size of one value, like a spreadsheet cell, cannot hold a table of several-megabyte values
/// however the check is written, so those checks ask here first.
pub fn unholdable(ctx: &Ctx, role: Role, table: &TableDef, rows: &[Row]) -> Option<String> {
    for row in rows {
        for (field, value) in table.schema.fields.iter().zip(row) {
            if let Some(why) = ctx.harness.cannot_hold(role, &field.ty, value) {
                ctx.note(format!(
                    "{role:?} cannot hold {value:?} in column {:?}: {why}",
                    field.name
                ));
                return Some(why);
            }
        }
    }
    None
}

/// `(id, v)` keyed by `id`, the workhorse of most checks.
pub fn pairs(name: &str) -> TableDef {
    TableDef::new(name, &[("id", T::Int64), ("v", T::Text)], &["id"])
}
pub fn pair(id: i64, v: &str) -> Row {
    vec![Cell::Int(id), Cell::text(v)]
}
pub fn many(ids: std::ops::Range<i64>, tag: &str) -> Vec<Row> {
    ids.map(|i| pair(i, &format!("{tag}-{i}"))).collect()
}

/// Splits rows into `lanes` lanes of up to two batches each.
pub fn split(rows: &[Row], lanes: usize) -> Vec<Vec<Vec<Row>>> {
    let mut out = vec![vec![vec![], vec![]]; lanes];
    for (i, row) in rows.iter().enumerate() {
        out[i % lanes][(i / lanes) % 2].push(row.clone());
    }
    out
}

fn canonical(rows: &[Row], schema: &Schema) -> Vec<Row> {
    let row = |r: &Row| r.iter().zip(&schema.fields).map(|(c, f)| c.canonical(&f.ty)).collect();
    let mut rows: Vec<Row> = rows.iter().map(row).collect();
    rows.sort();
    rows
}

fn describe(row: &Row, schema: &Schema) -> String {
    let cells = schema.fields.iter().zip(row).take(6);
    let shown: Vec<_> = cells.map(|(f, c)| format!("{}={c:?}", f.name)).collect();
    format!("({})", shown.join(", "))
}

/// The same rows, in any order. The message names what differs.
pub fn same(expected: &[Row], found: &[Row], schema: &Schema, what: &str) -> Result<()> {
    let (expected, found) = (canonical(expected, schema), canonical(found, schema));
    if expected == found {
        return Ok(());
    }
    let count = |rows: &[Row], row: &Row| rows.iter().filter(|r| *r == row).count();
    let missing = expected.iter().find(|r| count(&found, r) < count(&expected, r));
    let extra = found.iter().find(|r| count(&expected, r) < count(&found, r));
    let mut why = format!("{what}: expected {} rows, found {}", expected.len(), found.len());
    if let (Some(m), Some(e)) = (missing, extra) {
        // With the same key or first column, show just the values that changed.
        if m.first() == e.first() {
            for (f, (a, b)) in
                schema.fields.iter().zip(m.iter().zip(e)).filter(|(_, (a, b))| a != b)
            {
                why += &format!("; column {:?} of row {:?}: {a:?} became {b:?}", f.name, m[0]);
            }
            ensure!(false, "{why}");
        }
    }
    if let Some(m) = missing {
        why += &format!("; missing {}", describe(m, schema));
    }
    if let Some(e) = extra {
        why += &format!("; unexpected {}", describe(e, schema));
    }
    ensure!(false, "{why}");
    Ok(())
}

/// Checks a target through the harness.
pub fn target_holds(ctx: &Ctx, table: &TableDef, expected: &[Row], what: &str) -> Result<()> {
    let found = ctx.sandbox.read_target(table)?;
    ensure!(found.is_some(), "{what}: target {:?} does not exist", table.name);
    same(expected, &found.unwrap_or_default(), &table.schema, what)
}

/// Untouched: either it does not exist, or it holds no rows.
pub fn target_empty(ctx: &Ctx, table: &TableDef, what: &str) -> Result<()> {
    let found = ctx.sandbox.read_target(table)?.unwrap_or_default();
    ensure!(found.is_empty(), "{what}: {} rows are visible in {:?}", found.len(), table.name);
    Ok(())
}
