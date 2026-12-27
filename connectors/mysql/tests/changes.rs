//! What the conformance suite cannot know about reading changes from the binary log.

mod support;

use elver_sdk::protocol::*;
use elver_testkit::data::{Cell, Row};
use mysql::prelude::Queryable;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use support::*;

/// Keeps a copy of a table, up to date with its changes alone.
struct Follower {
    config: Value,
    table: String,
    position: Option<Value>,
    rows: BTreeMap<Row, Row>,
    more: bool,
    max_rejected: u64,
}

impl Follower {
    fn new(db: &Database, table: &str) -> Self {
        Self::with(db.settings(), table)
    }

    fn with(config: Value, table: &str) -> Self {
        let (table, rows) = (table.to_string(), BTreeMap::new());
        Self { config, table, position: None, rows, more: false, max_rejected: 0 }
    }

    /// Reads on. Returns the changes, in the order of their sequence numbers.
    fn read(&mut self, max_rows: Option<u64>) -> Result<Vec<Row>> {
        let source = try_connector(Role::Source, &self.config)?;
        let mode = ReadMode::Resume { position: self.position.clone(), max_rows };
        open(&source, &[&self.table], None, mode)?;
        let spec = ReadSpec { max_rejected: self.max_rejected, ..spec(3) };
        let plan = plan(&source, 0, spec)?;
        assert!(plan.changes);
        let (mut changes, _) = read(&source, 0, &plan)?;
        let width = plan.schema.fields.len();
        let number = |r: &Row| match r[width + 1] {
            Cell::Int(n) => n,
            _ => panic!("no sequence"),
        };
        changes.sort_by_key(number);
        if self.position.is_some() {
            assert!(changes.windows(2).all(|w| number(&w[0]) < number(&w[1])), "numbers repeat");
        }
        let place = |k: &String| plan.schema.fields.iter().position(|f| f.name == *k).unwrap();
        let key: Vec<_> = plan.key.iter().map(place).collect();
        for change in &changes {
            let id: Row = key.iter().map(|i| change[*i].clone()).collect();
            if change[width] == Cell::Bool(true) {
                self.rows.remove(&id);
            } else {
                self.rows.insert(id, change[..width].to_vec());
            }
        }
        let end = finish(&source)?;
        (self.position, self.more) = (end.position, end.more);
        Ok(changes)
    }

    /// Reads on, and says why that is not possible.
    fn lost(&mut self) -> String {
        let e = self.read(None).expect_err("the position is lost");
        assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
        e.message
    }

    /// The copy is what a new full read shows.
    fn check(&self, what: &str) {
        let source = connector(Role::Source, &self.config);
        open(&source, &[&self.table], None, ReadMode::Table).unwrap();
        let spec = ReadSpec { max_rejected: self.max_rejected, ..spec(1) };
        let plan = plan(&source, 0, spec).unwrap();
        let (mut now, _) = read(&source, 0, &plan).unwrap();
        now.sort();
        let mut copy: Vec<Row> = self.rows.values().cloned().collect();
        copy.sort();
        for (copy, now) in copy.iter().zip(&now) {
            assert_eq!(copy, now, "{what}");
        }
        assert_eq!(copy.len(), now.len(), "{what}");
    }
}

/// The same numbers in every run.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, end: u64) -> u64 {
        self.next() % end
    }
    fn digits(&mut self, count: usize) -> String {
        (0..count).map(|_| char::from(b'0' + self.below(10) as u8)).collect()
    }
}

/// Types with values at their limits and in between, as SQL.
fn types() -> Vec<(String, Vec<String>)> {
    let mut random = Random(88_172_645_463_325_252);
    let mut all: Vec<(String, Vec<String>)> = vec![];
    let mut add = |ty: &str, values: &[&str]| {
        all.push((ty.into(), values.iter().map(|v| v.to_string()).collect()));
    };
    add("tinyint(1)", &["0", "1"]);
    for (ty, bits) in
        [("tinyint", 8), ("smallint", 16), ("mediumint", 24), ("int", 32), ("bigint", 64)]
    {
        let (top, all) = ((1i128 << (bits - 1)) - 1, (1i128 << bits) - 1);
        add(ty, &["0", "-1", "1", &top.to_string(), &(-top - 1).to_string()]);
        add(&format!("{ty} unsigned"), &["0", "1", &all.to_string(), &(top + 1).to_string()]);
        add(&format!("{ty}(7) unsigned zerofill"), &["0", "5", &all.to_string()]);
    }
    add("year", &["0", "1901", "1970", "2155"]);
    add(
        "float",
        &["0", "-0e0", "0.1", "1e-38", "3.4028234e38", "-3.4028234e38", "16777216", "1e-45"],
    );
    add("float unsigned zerofill", &["0", "0.1", "1234567", "1e20"]);
    add("float(7,3)", &["0", "-0.1", "1234.567", "0.0625"]);
    add("double(12,4) unsigned zerofill", &["0", "0.1", "1234.5678"]);
    add(
        "double",
        &["0", "0.1", "-1.7976931348623157e308", "5e-324", "1e15", "1e16", "123456789012345678"],
    );
    add("binary(4)", &["''", "X'00'", "X'01000200'", "X'FF000000'", "'a'"]);
    add("varbinary(300)", &["''", "X'00'", "X'0100'", "repeat(X'FF00', 150)"]);
    add("tinyblob", &["''", "X'00FF'"]);
    add("blob", &["''", "repeat(X'00FF', 20000)"]);
    add("mediumblob", &["''", "repeat('x', 70000)"]);
    add("longblob", &["''", "repeat('y', 300000)"]);
    add("char(3)", &["''", "'a'", "' a'", "'äöü'", "'𝄞𝄞𝄞'"]);
    add("char(255)", &["''", "repeat('𝄞', 255)", "repeat('a', 255)"]);
    add("varchar(300)", &["''", "' a '", "repeat('ä', 300)", "'x\ny\0z'"]);
    add("tinytext", &["''", "'ä'"]);
    add("mediumtext", &["''", "repeat('ä', 50000)"]);
    add("longtext", &["''", "repeat('z', 300000)"]);
    add("longtext COMMENT 'JSON'", &["'{\"b\" :1,\"b\":2}'", "'[]'", "'null'"]);
    add("enum('','a','it''s','x,y','ä\\n\"')", &["''", "'a'", "'it''s'", "'x,y'", "'ä\\n\"'"]);
    add("set('a','it''s','ä','','\\0')", &["''", "'a,ä'", "'it''s'", "31"]);
    let many: Vec<_> = (0..300).map(|i| format!("'n{i}'")).collect();
    add(&format!("enum({})", many.join(",")), &["'n0'", "'n255'", "'n256'", "'n299'"]);
    let many = many[..64].join(",");
    add(&format!("set({many})"), &["'n0'", "'n63'", "'n0,n31,n32,n63'", "18446744073709551615"]);
    for bits in [1, 7, 8, 9, 12, 16, 17, 63, 64] {
        let top = (1u128 << bits) - 1;
        let some = random.next() as u128 & top;
        add(&format!("bit({bits})"), &["0", "1", &top.to_string(), &some.to_string()]);
    }
    let dates = ["'1000-01-01'", "'1969-12-31'", "'1970-01-01'", "'2024-02-29'", "'9999-12-31'"];
    add("date", &dates);
    add("date", &["'0000-00-00'", "'2024-00-00'", "'2024-05-00'", "'0001-01-01'"]);
    for digits in 0..=6 {
        let part = |random: &mut Random| match digits {
            0 => String::new(),
            _ => format!(".{}", random.digits(digits)),
        };
        let top = if digits > 0 { format!(".{}", "9".repeat(digits)) } else { String::new() };
        let mut times: Vec<_> =
            [format!("'23:59:59{top}'"), "'00:00:00'".into(), "'00:00:01'".into()].into();
        let mut wild =
            vec!["'838:59:59'".into(), "'-838:59:59'".into(), format!("'-00:00:00{top}'")];
        let mut moments: Vec<_> = dates.iter().map(|d| d.replace("' ", " ")).collect();
        moments.push(format!("'9999-12-31 23:59:59{top}'"));
        let mut stamps =
            vec!["'1970-01-01 00:00:01'".into(), format!("'2038-01-19 03:14:07{top}'")];
        for _ in 0..20 {
            let (h, m, s) = (random.below(24), random.below(60), random.below(60));
            let clock = format!("{h:02}:{m:02}:{s:02}{}", part(&mut random));
            let day = format!("{:02}-{:02}", random.below(12) + 1, random.below(28) + 1);
            times.push(format!("'{clock}'"));
            wild.push(format!("'-{}{clock}'", random.below(8)));
            moments.push(format!("'{}-{day} {clock}'", 1000 + random.below(9000)));
            stamps.push(format!("'{}-{day} {clock}'", 1971 + random.below(67)));
        }
        let of = |all: &[String]| all.to_vec();
        for (ty, values) in [
            (format!("time({digits})"), of(&times)),
            (format!("time({digits}) COMMENT 'any'"), of(&wild)),
            (format!("datetime({digits})"), of(&moments)),
            (format!("datetime({digits}) COMMENT 'zero'"), vec!["'0000-00-00'".into()]),
            (format!("timestamp({digits}) NULL"), of(&stamps)),
            (format!("timestamp({digits}) NULL COMMENT 'zero'"), vec!["'0000-00-00'".into()]),
        ] {
            add(&ty, &values.iter().map(|v| &**v).collect::<Vec<_>>());
        }
    }
    for (precision, scale) in [
        (1, 0),
        (1, 1),
        (5, 2),
        (9, 0),
        (9, 9),
        (10, 2),
        (18, 0),
        (18, 18),
        (19, 9),
        (20, 10),
        (28, 10),
        (38, 0),
        (38, 30),
        (38, 9),
        (39, 0),
        (50, 2),
        (65, 0),
        (65, 30),
    ] {
        let whole = precision - scale;
        let top = format!("{}.{}", "9".repeat(whole), "9".repeat(scale));
        let mut values = vec!["0".into(), top.clone(), format!("-{top}")];
        for _ in 0..20 {
            let (a, b) = (random.below(whole as u64 + 1), random.below(scale as u64 + 1));
            let (a, b) = (random.digits(a as usize), random.digits(b as usize));
            values.push(format!("{}0{a}.{b}", if random.below(2) == 0 { "-" } else { "" }));
        }
        let values: Vec<_> = values.iter().map(|v| &**v).collect();
        add(&format!("decimal({precision},{scale})"), &values);
        let some: Vec<_> = values.iter().filter(|v| !v.starts_with('-')).copied().collect();
        add(&format!("decimal({precision},{scale}) unsigned zerofill"), &some);
    }
    let shapes = [
        "ST_GeomFromText('POINT(1 2)')",
        "ST_GeomFromText('POINT(1 2)', 4326)",
        "ST_GeomFromText('LINESTRING(0 0,1.5 -1)')",
        "ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))')",
        "ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))')",
    ];
    add("geometry", &shapes);
    add("point", &shapes[..1]);
    if is_maria() {
        let mut ids = vec![
            "'00000000-0000-0000-0000-000000000000'".to_string(),
            "'ffffffff-ffff-ffff-ffff-ffffffffffff'".into(),
        ];
        // Whether the server turns one around depends on some of its bits.
        for _ in 0..200 {
            let (a, b) = (random.next(), random.next());
            ids.push(format!(
                "'{:08x}-{:04x}-{:04x}-{:04x}-{:012x}'",
                a as u32,
                a >> 32 & 0xffff,
                a >> 48,
                b & 0xffff,
                b >> 16
            ));
        }
        add("uuid", &ids.iter().map(|v| &**v).collect::<Vec<_>>());
        add("json", &["'{\"b\" :1}'", "'[1.0]'"]);
        add("inet6", &["'::'", "'::1'", "'2001:db8::ff00:42:8329'", "'::ffff:1.2.3.4'"]);
        add("inet4", &["'0.0.0.0'", "'1.0.0.0'", "'255.255.255.255'", "'10.0.0.1'"]);
        for ty in [
            "varchar(5000) COMPRESSED",
            "text COMPRESSED",
            "longtext COMPRESSED",
            "text COMPRESSED CHARACTER SET latin1",
            "varchar(900) COMPRESSED CHARACTER SET utf16",
        ] {
            add(ty, &["''", "'ä'", "repeat('ab', 300)", "repeat('ü', 80)"]);
        }
        for ty in ["varbinary(5000) COMPRESSED", "blob COMPRESSED", "longblob COMPRESSED"] {
            add(ty, &["''", "X'00'", "repeat(X'00FF', 2000)"]);
        }
    } else {
        add("point SRID 4326", &["ST_GeomFromText('POINT(1 2)', 4326)"]);
        let keys: Vec<_> = (0..200).map(|i| format!("\"k{i}\":{i}")).collect();
        let long = format!("'{{{}}}'", keys.join(","));
        let big = format!("'[\"{}\",{}]'", "x".repeat(70_000), vec!["70000"; 3000].join(","));
        add(
            "json",
            &[
                "'null'",
                "'true'",
                "'false'",
                "'0'",
                "'-1'",
                "'32767'",
                "'32768'",
                "'-2147483649'",
                "'18446744073709551615'",
                "'-9223372036854775808'",
                "'1.5'",
                "'1e100'",
                "'1.0'",
                "'0.1'",
                "'1e-7'",
                "'12345678901234567890123'",
                "'\"\"'",
                r#"'"a\\"\\\\b\\n\\u0001\\u001f/ä𝄞"'"#,
                "'[]'",
                "'{}'",
                "'[1,[2,[3,{\"a\":[]}]]]'",
                "'{\"b\":1,\"a\":{\"\":null},\"aa\":[true,false]}'",
                &long,
                &big,
                "CAST(1.50 AS JSON)",
                "CAST(CAST(-0.05 AS DECIMAL(10,4)) AS JSON)",
                "CAST(DATE'2024-02-03' AS JSON)",
                "CAST(TIME'-01:02:03.5' AS JSON)",
                "CAST(TIMESTAMP'2024-02-03 04:05:06.7' AS JSON)",
                "CAST(X'00FF41' AS JSON)",
                "CAST(YEAR('2024-01-01') AS JSON)",
                "JSON_ARRAY(1e0, 1e15, 1e17, 123456789.125e0)",
                "CAST(b'101' AS JSON)",
                "CAST(ST_GeomFromText('POINT(1 2)') AS JSON)",
            ],
        );
    }
    let vector = if is_maria() { version().1 >= (11, 7) } else { version().1 >= (9, 0) };
    let make = if is_maria() { "VEC_FromText" } else { "STRING_TO_VECTOR" };
    if vector {
        add("vector(2)", &[&format!("{make}('[1,2.5]')"), &format!("{make}('[-1e30,0.1]')")]);
    }
    all
}

/// Every value looks the same in the log as in a full read, both as its own type and as text.
#[test]
fn every_type_looks_the_same_as_in_a_full_read() {
    let db = Database::new();
    let mut client = db.client();
    client.query_drop("SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'").unwrap();
    for (ty, values) in types() {
        let short: String = ty.chars().take(60).collect();
        client.query_drop("DROP TABLE IF EXISTS t").unwrap();
        let create =
            format!("CREATE TABLE t (id int PRIMARY KEY, v {ty}, w {ty}) CHARACTER SET utf8mb4");
        client.query_drop(&create).unwrap_or_else(|e| panic!("{short}: {e}"));
        let mut own = Follower::new(&db, "t");
        own.max_rejected = 1000;
        let mut text =
            Follower::with(json!({"url": db.url(), "types": {"v": "text", "w": "text"}}), "t");
        own.read(None).unwrap_or_else(|e| panic!("{short}: {e}"));
        text.read(None).unwrap_or_else(|e| panic!("{short}: {e}"));
        for (i, value) in values.iter().enumerate() {
            let sql = format!("INSERT INTO t VALUES ({i}, {value}, NULL)");
            client.query_drop(&sql).unwrap_or_else(|e| panic!("{short}: {e}"));
        }
        client.query_drop("INSERT INTO t (id) VALUES (-1)").unwrap();
        client.query_drop("UPDATE t SET w = v WHERE id % 2 = 0").unwrap();
        client.query_drop("DELETE FROM t WHERE id = 1").unwrap();
        for copy in [&mut own, &mut text] {
            copy.read(None).unwrap_or_else(|e| panic!("{short}: {e}"));
            copy.check(&short);
        }
        let expected = values.len() + usize::from(values.len() == 1);
        assert_eq!(text.rows.len(), expected, "{short}");
    }
}
