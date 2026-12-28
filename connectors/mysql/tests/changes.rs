//! What the conformance suite cannot know about reading changes from the binary log.

mod support;

use elver_sdk::protocol::*;
use elver_testkit::data::{Cell, Row};
use elver_testkit::driver::discover;
use mysql::prelude::Queryable;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;
use support::*;

static SETTINGS: RwLock<()> = RwLock::new(());

/// Held by tests that need the settings of the server, and its log, to stay as they are.
fn shared() -> RwLockReadGuard<'static, ()> {
    SETTINGS.read().unwrap_or_else(|e| e.into_inner())
}

/// Held by tests that change them for everybody.
fn alone() -> RwLockWriteGuard<'static, ()> {
    SETTINGS.write().unwrap_or_else(|e| e.into_inner())
}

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
    let _shared = shared();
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
        // Once more in a transaction that MySQL compresses, or in events that MariaDB does.
        let compress = match is_maria() {
            true => "SET GLOBAL log_bin_compress = ON",
            false => "SET SESSION binlog_transaction_compression = ON",
        };
        client.query_drop(compress).unwrap();
        client.query_drop("BEGIN").unwrap();
        client.query_drop("UPDATE t SET w = v WHERE id % 2 = 1").unwrap();
        client.query_drop("INSERT INTO t SELECT id + 5000, w, v FROM t").unwrap();
        client.query_drop("DELETE FROM t WHERE id > 5002").unwrap();
        client.query_drop("COMMIT").unwrap();
        client.query_drop(compress.replace("= ON", "= OFF")).unwrap();
        for copy in [&mut own, &mut text] {
            copy.read(None).unwrap_or_else(|e| panic!("{short}, compressed: {e}"));
            copy.check(&short);
        }
        let kept: Vec<_> = (-1..values.len() as i64).filter(|id| *id != 1).collect();
        let again = kept.iter().filter(|id| **id <= 2).count();
        assert_eq!(text.rows.len(), kept.len() + again, "{short}");
    }
}

/// Text of every character set of the server, whatever its characters are.
#[test]
fn every_character_set_is_read_as_the_server_does() {
    let _shared = shared();
    let db = Database::new();
    let mut client = db.client();
    let sets: Vec<String> = client
        .query("SELECT character_set_name FROM information_schema.character_sets ORDER BY 1")
        .unwrap();
    assert!(sets.len() > 35, "{sets:?}");
    let columns: Vec<_> = sets
        .iter()
        .filter(|s| *s != "binary")
        .map(|s| {
            format!(
                "c_{s} varchar(900) CHARACTER SET {s}, e_{s} enum('x','ä') CHARACTER SET utf8mb4"
            )
        })
        .collect();
    client
        .query_drop(format!(
            "CREATE TABLE t (id int PRIMARY KEY, {}) ROW_FORMAT=DYNAMIC",
            columns.join(", ")
        ))
        .unwrap_or_else(|e| panic!("{e}"));
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    // Each set takes what it has, and the rest turns into question marks.
    client.query_drop("SET SESSION sql_mode = ''").unwrap();
    let mut random = Random(2_463_534_242);
    let ranges: [(u64, u64); 9] = [
        (0x20, 0x7f),
        (0xa0, 0x180),
        (0x370, 0x530),
        (0x5d0, 0x5eb),
        (0xe01, 0xe5c),
        (0x3041, 0x30ff),
        (0x4e00, 0x9fa0),
        (0xac00, 0xd7a4),
        (0x1f300, 0x1f600),
    ];
    for id in 0..40 {
        let text: String = (0..40)
            .filter_map(|_| {
                let (from, to) =
                    ranges[random.below(if id < 20 { 9 } else { 1 + id % 8 }) as usize];
                char::from_u32((from + random.below(to - from)) as u32)
            })
            .filter(|c| !matches!(c, '\'' | '\\'))
            .collect();
        let values: Vec<_> = (1..sets.len()).map(|_| format!("'{text}', 'ä'")).collect();
        client
            .query_drop(format!("INSERT IGNORE INTO t VALUES ({id}, {})", values.join(", ")))
            .unwrap();
    }
    assert_eq!(copy.read(None).unwrap().len(), 40);
    copy.check("text");
    // All single bytes, for the sets that have only those.
    for set in ["latin1", "cp1250", "koi8r", "cp850", "latin2", "greek", "hebrew", "tis620"] {
        let all: String = (1..=255).map(|b| format!("{b:02X}")).collect();
        let sql = format!("INSERT INTO t (id, c_{set}) SELECT max(id) + 1, _{set} X'{all}' FROM t");
        client.query_drop(sql).unwrap();
    }
    copy.read(None).unwrap();
    copy.check("bytes");
}

/// Each change of the table either makes no difference that is not in the log, or is reported.
#[test]
fn changes_of_the_table_are_followed_or_reported() {
    let _shared = shared();
    let both_lost = [
        "TRUNCATE t",
        "TRUNCATE TABLE t; INSERT INTO t VALUES (1, 1, 'a')",
        "DROP TABLE t; CREATE TABLE t (id int PRIMARY KEY, n int, v varchar(20))",
        "ALTER TABLE t ADD COLUMN c int DEFAULT 5",
        "ALTER TABLE t ADD COLUMN c int NOT NULL",
        "ALTER TABLE t ADD COLUMN c int DEFAULT 5; ALTER TABLE t ALTER c DROP DEFAULT",
        "ALTER TABLE t ADD COLUMN c int AS (n + 1) STORED",
        "ALTER TABLE t ADD COLUMN c int AS (n + 1) VIRTUAL",
        "ALTER TABLE t ADD COLUMN c int UNIQUE AUTO_INCREMENT",
        "ALTER TABLE t MODIFY n varchar(20)",
        "ALTER TABLE t MODIFY n smallint",
        "ALTER TABLE t MODIFY n int unsigned",
        "ALTER TABLE t MODIFY v varchar(12)",
        "ALTER TABLE t MODIFY v varchar(20) CHARACTER SET latin1",
        "ALTER TABLE t MODIFY n bigint, MODIFY v varchar(5)",
        "ALTER TABLE t MODIFY n smallint; ALTER TABLE t MODIFY n int",
        "ALTER TABLE t CHANGE v w varchar(20)",
        "ALTER TABLE t CHANGE v w varchar(20); ALTER TABLE t CHANGE w v varchar(20)",
        "ALTER TABLE t RENAME COLUMN v TO w",
        "ALTER TABLE t ADD c int; UPDATE t SET c = 1; ALTER TABLE t DROP c; ALTER TABLE t ADD c int",
        "ALTER TABLE t DROP v; ALTER TABLE t ADD v varchar(20)",
        "ALTER TABLE t DROP v, ADD v varchar(20)",
        "ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (id, v)",
        "ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (n)",
        "RENAME TABLE t TO u; CREATE TABLE t LIKE u",
        "ALTER TABLE t RENAME TO u; RENAME TABLE u TO t",
        "SET sql_log_bin = 0; ALTER TABLE t ADD c int",
        "SET sql_log_bin = 0; ALTER TABLE t MODIFY n bigint",
        "SET binlog_row_image = 'MINIMAL'; UPDATE t SET n = 5 WHERE id = 1",
        "SET binlog_row_image = 'NOBLOB'; ALTER TABLE t MODIFY v text; UPDATE t SET n = 5 WHERE id = 1",
        "CREATE TABLE p (id int PRIMARY KEY); SET foreign_key_checks = 0; \
         ALTER TABLE t ADD FOREIGN KEY (n) REFERENCES p (id) ON DELETE SET NULL",
        "ALTER TABLE t PARTITION BY RANGE (id) (PARTITION a VALUES LESS THAN (5), \
         PARTITION b VALUES LESS THAN MAXVALUE); ALTER TABLE t TRUNCATE PARTITION a",
        "ALTER TABLE t PARTITION BY RANGE (id) (PARTITION a VALUES LESS THAN (5), \
         PARTITION b VALUES LESS THAN MAXVALUE); ALTER TABLE t DROP PARTITION a",
        "ALTER TABLE t PARTITION BY RANGE (id) (PARTITION a VALUES LESS THAN (5), \
         PARTITION b VALUES LESS THAN MAXVALUE); CREATE TABLE x (id int PRIMARY KEY, n int, \
         v varchar(20)) CHARACTER SET utf8mb3; ALTER TABLE t EXCHANGE PARTITION a WITH TABLE x",
    ];
    let both_followed = [
        "ALTER TABLE t ADD COLUMN c int; INSERT INTO t VALUES (50, 1, 'x', 5)",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t ADD COLUMN c int; \
         UPDATE t SET c = 7 WHERE id = 3",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t ADD c int AFTER id, ADD d text FIRST; \
         INSERT INTO t VALUES ('q', 52, 8, 1, 'x')",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t DROP COLUMN n; INSERT INTO t VALUES (52, 'y')",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t MODIFY n int AFTER v; \
         INSERT INTO t VALUES (52, 'y', 2)",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t MODIFY v varchar(300); \
         INSERT INTO t VALUES (52, 1, repeat('x', 300))",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t MODIFY v longtext; \
         INSERT INTO t VALUES (52, 1, repeat('x', 30000))",
        "INSERT INTO t VALUES (51, -1, 'x'); ALTER TABLE t MODIFY n bigint NOT NULL; \
         INSERT INTO t VALUES (52, 10000000000, 'x')",
        "INSERT INTO t VALUES (51, -1, 'ä'); ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4; \
         INSERT INTO t VALUES (52, 1, '𝄞')",
        "ALTER TABLE t ADD a int FIRST; INSERT INTO t VALUES (5, 51, 1, 'x'); \
         ALTER TABLE t ADD b text AFTER n, MODIFY v varchar(50) FIRST; \
         INSERT INTO t VALUES ('v', 6, 52, 2, 'b'); ALTER TABLE t DROP n, ADD (c int, d int); \
         INSERT INTO t VALUES ('v', 7, 53, 'b', 8, 9); ALTER TABLE t DROP c; UPDATE t SET d = 1",
        "ALTER TABLE t MODIFY n int NOT NULL DEFAULT 3, ALTER v SET DEFAULT 'q'; \
         INSERT INTO t (id) VALUES (53)",
        "ALTER TABLE t ADD INDEX i (n), ADD UNIQUE (v), COMMENT 'more'; DROP INDEX i ON t; \
         CREATE INDEX j ON t (v); UPDATE t SET n = n + 1",
        "OPTIMIZE TABLE t; ANALYZE TABLE t; ALTER TABLE t FORCE; UPDATE t SET n = 0",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t PARTITION BY HASH (id) PARTITIONS 3; \
         INSERT INTO t VALUES (52, 1, 'x'); ALTER TABLE t REMOVE PARTITIONING",
        "ALTER TABLE t ADD c enum('a', 'b'), ADD d decimal(5, 2), ADD e datetime; \
         UPDATE t SET c = 'b', d = 1.5, e = '2024-01-02 03:04:05'",
        "CREATE TABLE x (id int PRIMARY KEY); INSERT INTO x VALUES (1); TRUNCATE x; DROP TABLE x; \
         DELETE FROM t WHERE id = 2",
        "CREATE TEMPORARY TABLE t (a int); INSERT INTO t VALUES (1); DROP TEMPORARY TABLE t; \
         DELETE FROM t WHERE id = 2",
        "CREATE TABLE x AS SELECT * FROM t; INSERT INTO x SELECT id + 100, n, v FROM t; \
         INSERT INTO t SELECT id + 100, n, v FROM t",
        "CREATE TABLE IF NOT EXISTS t (a int); DELETE FROM t WHERE id = 3",
        "CREATE TRIGGER tr BEFORE UPDATE ON t FOR EACH ROW SET NEW.n = 77; UPDATE t SET v = 'z' WHERE id = 4",
        "CREATE PROCEDURE pr() INSERT INTO t VALUES (60, 1, 'p'); CALL pr()",
        "REPLACE INTO t VALUES (1, 100, 'new'); INSERT INTO t VALUES (2, 1, 'x') ON DUPLICATE KEY \
         UPDATE n = 55; INSERT IGNORE INTO t VALUES (3, 1, 'no')",
        "CREATE TABLE p (id int PRIMARY KEY); INSERT INTO p SELECT id FROM t; \
         ALTER TABLE t ADD FOREIGN KEY (id) REFERENCES p (id); DELETE FROM t WHERE id = 6",
        "SET sql_log_bin = 0; ALTER TABLE t COMMENT 'no matter'; SET sql_log_bin = 1; \
         DELETE FROM t WHERE id = 6",
    ];
    let maria_lost = [
        "CREATE OR REPLACE TABLE t (id int PRIMARY KEY, n int, v varchar(20))",
        "ALTER TABLE t ADD SYSTEM VERSIONING",
        "ALTER IGNORE TABLE t ADD UNIQUE (n)",
    ];
    let maria_followed = [
        "ALTER ONLINE TABLE t ADD c int, ALGORITHM=INSTANT; DELETE FROM t WHERE id = 2",
        "SET STATEMENT lock_wait_timeout = 5 FOR ALTER TABLE t ADD c int; DELETE FROM t WHERE id = 2",
        "INSERT INTO t VALUES (70, 1, 'x') RETURNING id; DELETE FROM t WHERE id = 2 RETURNING n",
        "ALTER TABLE t MODIFY n int INVISIBLE; DELETE FROM t WHERE id = 2",
        "CREATE SEQUENCE s; SELECT nextval(s); INSERT INTO t VALUES (70, nextval(s), 'x')",
    ];
    let mysql_followed = [
        "ALTER TABLE t ALTER COLUMN n SET INVISIBLE; DELETE FROM t WHERE id = 2",
        "ALTER TABLE t ADD COLUMN c int, ALGORITHM=INSTANT; UPDATE t SET c = 5; \
         ALTER TABLE t DROP COLUMN c, ALGORITHM=INSTANT; INSERT INTO t VALUES (70, 1, 'x')",
        "SET binlog_row_value_options = 'PARTIAL_JSON'; ALTER TABLE t ADD j json; \
         UPDATE t SET j = '{\"a\":[1,2,3],\"b\":\"text that is long enough to be worth it\"}'; \
         UPDATE t SET j = JSON_SET(j, '$.a[1]', 9), n = 2; UPDATE t SET j = JSON_REMOVE(j, '$.a[0]')",
        "CREATE INDEX f ON t ((n * 2)); DELETE FROM t WHERE id = 2",
    ];
    let (mut lost, mut followed) = (both_lost.to_vec(), both_followed.to_vec());
    if is_maria() {
        lost.extend(maria_lost);
        followed.extend(maria_followed);
    } else {
        followed.extend(mysql_followed);
    }
    let all = lost.iter().map(|s| (s, false)).chain(followed.iter().map(|s| (s, true)));
    let mut wrong = vec![];
    for (sql, followed) in all {
        let db = Database::new();
        db.run(
            "CREATE TABLE t (id int PRIMARY KEY, n int, v varchar(20)) CHARACTER SET utf8mb3;\n\
             INSERT INTO t SELECT 1, 1, '1abc' UNION SELECT 2, 2, '2abc' UNION SELECT 3, 3, '3abc' \
             UNION SELECT 4, 4, '4abc' UNION SELECT 5, 5, '5abc' UNION SELECT 6, 6, '6abc'",
        );
        let mut copy = Follower::new(&db, "t");
        copy.read(None).unwrap();
        let mut client = db.client();
        for sql in sql.split("; ") {
            let result = client.query_iter(sql).map(drop);
            result.unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        match copy.read(None) {
            Err(e) if followed => wrong.push(format!("{sql}: {e}")),
            // Nor could a new copy be followed.
            Err(e) if e.message.contains("foreign key") && !logs_cascades() => {
                assert_eq!(e.class, ErrorClass::Config, "{sql}: {e}")
            }
            Err(e) => assert_eq!(e.class, ErrorClass::PositionLost, "{sql}: {e}"),
            Ok(_) if !followed => wrong.push(format!("{sql}: nobody noticed")),
            Ok(_) => {
                // Columns may have come or gone, which the copy only learns with each row.
                db.run("UPDATE t SET v = concat('z', id)");
                let read = copy.read(None).unwrap_or_else(|e| panic!("{sql}: {e}"));
                assert!(!read.is_empty(), "{sql}");
                copy.check(sql);
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An added column shows up in the catalog before it shows up in the log.
#[test]
fn a_column_added_while_older_changes_wait_is_followed() {
    let _shared = shared();
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, n int);\nINSERT INTO t VALUES (1, 1)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    for i in 10..20 {
        db.run(&format!("INSERT INTO t (id) VALUES ({i})"));
    }
    db.run("ALTER TABLE t ADD COLUMN c int;\nINSERT INTO t VALUES (30, 1, 1)");
    let mut steps = 0;
    while {
        copy.read(Some(2)).unwrap();
        copy.more
    } {
        steps += 1;
    }
    assert!(steps >= 4, "{steps}");
    // The copy learns about the column with each row.
    db.run("UPDATE t SET n = id + 100");
    copy.read(None).unwrap();
    copy.check("steps");
}

/// Every way in which rows are told apart, and keys that change.
#[test]
fn keys_of_every_kind_work() {
    let _shared = shared();
    let db = Database::new();
    db.run(
        "CREATE TABLE a (x varchar(9), y int, v text, PRIMARY KEY (y, x)) CHARACTER SET utf8mb4;\n\
         INSERT INTO a VALUES ('a', 1, '1'), ('b', 1, '2'), ('c', 2, '3');\n\
         CREATE TABLE b (v int, k varbinary(9) NOT NULL, n int, UNIQUE (n), UNIQUE (k));\n\
         INSERT INTO b VALUES (1, 'a', NULL), (2, 'b', 1);\n\
         CREATE TABLE c (d decimal(5,2) NOT NULL, t datetime(3) NOT NULL, b bit(3) NOT NULL, \
             v int, UNIQUE (d, t, b));\n\
         INSERT INTO c VALUES (1.5, '2024-01-02 03:04:05.678', 5, 1)",
    );
    let mut copies: Vec<_> = ["a", "b", "c"].map(|t| Follower::new(&db, t)).into();
    for copy in &mut copies {
        copy.read(None).unwrap();
    }
    db.run(
        // Only the case differs, so it is the same key for the server but not for others.
        "UPDATE a SET x = 'A' WHERE x = 'a';\n\
         UPDATE a SET y = y + 1 ORDER BY y DESC;\n\
         UPDATE a SET x = 'z' WHERE x = 'b';\nUPDATE a SET x = 'b' WHERE x = 'c';\n\
         UPDATE a SET x = 'c' WHERE x = 'z';\nDELETE FROM a WHERE x = 'A';\n\
         UPDATE b SET k = 'c' WHERE k = 'a';\nUPDATE b SET k = 'a' WHERE k = 'b';\n\
         UPDATE b SET v = 9 WHERE n IS NULL;\nINSERT INTO b VALUES (5, 'b', NULL);\n\
         UPDATE c SET d = 2, v = 2;\nUPDATE c SET b = 1, v = 3;\nINSERT INTO c VALUES (0, '0001-01-01', 0, 0)",
    );
    for copy in &mut copies {
        copy.read(None).unwrap();
        copy.check(&copy.table);
    }
    db.run("CREATE TABLE d (n int UNIQUE, v text NOT NULL, UNIQUE (v(10)))");
    let e = Follower::new(&db, "d").read(None).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains("add a primary key"), "{e}");
}

/// Nothing of a transaction that was undone is seen, and one that was prepared counts from its end.
#[test]
fn transactions_count_when_they_are_decided() {
    let _shared = shared();
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, v int);\nCREATE TABLE u (id int PRIMARY KEY, v int)",
    );
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    let mut other = Follower::new(&db, "u");
    other.read(None).unwrap();
    db.run(
        "BEGIN;\nINSERT INTO t VALUES (1, 1);\nROLLBACK;\n\
         BEGIN;\nINSERT INTO t VALUES (2, 2);\nSAVEPOINT a;\nINSERT INTO t VALUES (3, 3);\n\
         SAVEPOINT \"b `c\";\nINSERT INTO u VALUES (4, 4);\nROLLBACK TO a;\n\
         INSERT INTO t VALUES (5, 5);\nCOMMIT",
    );
    assert_eq!(copy.read(None).unwrap().len(), 2);
    copy.check("savepoints");

    let id = |n: u32| format!("'{}{n}', X'00FF', 7", db.name);
    let xa = |n: u32, sql: &str| {
        let id = id(n);
        db.run(&format!("XA START {id};\n{sql};\nXA END {id};\nXA PREPARE {id}"));
    };
    let before = copy.position.clone();
    xa(1, "INSERT INTO t VALUES (10, 1), (11, 1);\nINSERT INTO u VALUES (10, 1);\nUPDATE t SET v = 2 WHERE id = 10");
    xa(2, "INSERT INTO t VALUES (20, 1)");
    db.run("INSERT INTO t VALUES (30, 1)");
    assert_eq!(copy.read(None).unwrap().len(), 1);
    copy.check("prepared");
    db.run(&format!(
        "INSERT INTO t VALUES (31, 1);\nXA COMMIT {};\nUPDATE t SET v = 9 WHERE id = 11",
        id(1)
    ));
    assert_eq!(copy.read(None).unwrap().len(), 5);
    copy.check("committed");
    db.run(&format!("XA ROLLBACK {};\nINSERT INTO t VALUES (32, 1)", id(2)));
    assert_eq!(copy.read(None).unwrap().len(), 1);
    copy.check("rolled back");
    other.read(None).unwrap();
    other.check("the other table");
    // All of it at once, and in small steps.
    for max in [None, Some(1)] {
        let mut again = Follower::new(&db, "t");
        again.position = before.clone();
        again.rows = [2, 5].map(|i| (vec![Cell::Int(i)], vec![Cell::Int(i), Cell::Int(i)])).into();
        while {
            again.read(max).unwrap();
            again.more
        } {}
        again.check("at once");
    }
    let id = id(3);
    db.run(&format!(
        "XA START {id};\nINSERT INTO t VALUES (40, 1);\nXA END {id};\nXA COMMIT {id} ONE PHASE"
    ));
    assert_eq!(copy.read(None).unwrap().len(), 1);
}

/// One that was prepared before the first copy is waited for, since nobody could tell that it is
/// missing.
#[test]
fn a_prepared_transaction_delays_the_first_copy() {
    let _shared = shared();
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY)");
    let id = format!("'{}'", db.name);
    db.run(&format!("XA START {id};\nINSERT INTO t VALUES (1);\nXA END {id};\nXA PREPARE {id}"));
    let e = Follower::new(&db, "t").read(None).unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    db.run(&format!("XA COMMIT {id}"));
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    assert_eq!(copy.rows.len(), 1);
}

/// Tables of MariaDB with columns that nobody sees.
#[test]
fn tables_with_hidden_columns() {
    let _shared = shared();
    let db = Database::new();
    if !is_maria() {
        db.run(
            "SET SESSION sql_generate_invisible_primary_key = ON;\n\
             CREATE TABLE t (v int, w int AS (v + 1) VIRTUAL, x int AS (v + 2) STORED);\n\
             CREATE INDEX f ON t ((v * 2));\nINSERT INTO t (v) VALUES (1), (2)",
        );
        let mut copy = Follower::new(&db, "t");
        copy.read(None).unwrap();
        db.run("UPDATE t SET v = 5 WHERE v = 1;\nINSERT INTO t (v) VALUES (7);\nDELETE FROM t WHERE v = 2");
        assert_eq!(copy.read(None).unwrap().len(), 3);
        copy.check("t");
        return;
    }
    db.run(
        "CREATE TABLE long_key (id int PRIMARY KEY, v text, w text, UNIQUE (v), UNIQUE (w, v));\n\
         INSERT INTO long_key VALUES (1, 'a', 'b');\n\
         CREATE TABLE implicit (id int PRIMARY KEY, v int) WITH SYSTEM VERSIONING;\n\
         INSERT INTO implicit VALUES (1, 1), (2, 2), (3, 3);\nUPDATE implicit SET v = 7 WHERE id = 2;\n\
         CREATE TABLE explicit (id int PRIMARY KEY, v int, \
             a timestamp(6) GENERATED ALWAYS AS ROW START INVISIBLE, \
             b timestamp(6) GENERATED ALWAYS AS ROW END INVISIBLE, w int, \
             PERIOD FOR SYSTEM_TIME (a, b)) WITH SYSTEM VERSIONING;\n\
         INSERT INTO explicit (id, v, w) VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)",
    );
    let mut copy = Follower::new(&db, "long_key");
    copy.read(None).unwrap();
    db.run("INSERT INTO long_key VALUES (2, 'b', 'c');\nUPDATE long_key SET v = 'q' WHERE id = 1");
    copy.read(None).unwrap();
    copy.check("long_key");
    db.run("ALTER TABLE long_key ADD c int;\nINSERT INTO long_key VALUES (3, 'c', 'c', 3);\nALTER TABLE long_key DROP INDEX v;\nUPDATE long_key SET c = 5");
    copy.read(None).unwrap();
    copy.check("without one");
    for table in ["implicit", "explicit"] {
        let mut copy = Follower::new(&db, table);
        copy.read(None).unwrap_or_else(|e| panic!("{table}: {e}"));
        assert_eq!(copy.rows.len(), 3);
        db.run(&format!(
            "UPDATE {table} SET v = v + 1;\nDELETE FROM {table} WHERE id = 1;\n\
             UPDATE {table} SET id = 9 WHERE id = 3;\nINSERT INTO {table} (id, v) VALUES (4, 4);\n\
             REPLACE INTO {table} (id, v) VALUES (2, 22);\nDELETE FROM {table} WHERE id = 4;\n\
             INSERT INTO {table} (id, v) VALUES (4, 5)"
        ));
        copy.read(None).unwrap_or_else(|e| panic!("{table}: {e}"));
        copy.check(table);
        db.run(&format!("DELETE HISTORY FROM {table};\nUPDATE {table} SET v = 0 WHERE id = 4"));
        copy.read(None).unwrap_or_else(|e| panic!("{table}: {e}"));
        copy.check(table);
    }
    // The server logs statements for this kind, whatever its settings say.
    db.run(
        "CREATE TABLE numbered (id int PRIMARY KEY, v int, \
             a bigint unsigned GENERATED ALWAYS AS ROW START, \
             b bigint unsigned GENERATED ALWAYS AS ROW END, \
             PERIOD FOR SYSTEM_TIME (a, b)) WITH SYSTEM VERSIONING",
    );
    let e = Follower::new(&db, "numbered").read(None).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains("version it by timestamps"), "{e}");
}

/// Stops the writers of a test, also when it fails.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
    }
}

/// The first copy and the log meet exactly, and a read never ends within a transaction, so money
/// that moves between accounts always adds up.
#[test]
fn the_copy_and_the_log_meet_while_others_write() {
    let _shared = shared();
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, v int NOT NULL, w varchar(20)) CHARACTER SET utf8mb4",
    );
    let rows: Vec<_> = (0..500).map(|i| format!("({i}, 100, 'x')")).collect();
    db.run(&format!("INSERT INTO t VALUES {}", rows.join(",")));
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let _stop = Stop(&done);
        for writer in 1..=4u64 {
            let (db, done) = (&db, &done);
            scope.spawn(move || {
                let mut client = db.client();
                let mut random = Random(writer * 7_919);
                let mut new = 1_000_000 * writer;
                while !done.load(Relaxed) {
                    let (a, b) = (random.below(500), random.below(500));
                    // Always in the same order, so that nobody waits for each other.
                    let sql = format!(
                        "UPDATE t SET v = v + IF(id = {a}, -1, 1) WHERE id IN ({a}, {b}) AND {a} <> {b}"
                    );
                    client.query_drop("BEGIN").unwrap();
                    let ok = client.query_drop(sql).is_ok();
                    if ok && random.below(3) == 0 {
                        client.query_drop(format!("INSERT INTO t VALUES ({new}, 0, 'new')")).unwrap();
                        client.query_drop(format!("DELETE FROM t WHERE id = {}", new - 5)).unwrap();
                        new += 1;
                    }
                    let end = if ok && random.below(5) > 0 { "COMMIT" } else { "ROLLBACK" };
                    client.query_drop(end).unwrap();
                }
            });
        }
        let sum = |copy: &Follower| -> i64 {
            let value = |r: &Row| if let Cell::Int(v) = r[1] { v } else { panic!("{r:?}") };
            copy.rows.values().map(value).sum()
        };
        let mut copies: Vec<Follower> = vec![];
        for round in 0..12 {
            let mut copy = Follower::new(&db, "t");
            copy.read(None).unwrap();
            copies.push(copy);
            for (i, copy) in copies.iter_mut().enumerate() {
                assert_eq!(sum(copy), 50_000, "copy {i} in round {round}");
                copy.read((i % 3 > 0).then_some(1 + 50 * i as u64)).unwrap();
            }
        }
        done.store(true, Relaxed);
        std::thread::sleep(Duration::from_millis(300));
        for copy in &mut copies {
            while {
                copy.read(Some(5000)).unwrap();
                assert_eq!(sum(copy), 50_000);
                copy.more
            } {}
            copy.check("the end");
        }
    });
}

/// Events longer than a packet of the protocol, and transactions that MySQL packs into one event.
#[test]
fn large_and_compressed_transactions() {
    let _shared = shared();
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, v longblob, w longtext) CHARACTER SET utf8mb4;\n\
         CREATE TABLE other (id int PRIMARY KEY, v longtext) CHARACTER SET utf8mb4",
    );
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    let modes =
        if is_maria() { &[""][..] } else { &["", "SET binlog_transaction_compression = ON;\n"] };
    for (n, mode) in modes.iter().enumerate() {
        let id = n * 10;
        db.run(&format!(
            "{mode}BEGIN;\nINSERT INTO t VALUES ({id}, repeat('ab', 6000000), 'x');\n\
             UPDATE t SET v = concat(v, 'c'), w = 'y' WHERE id = {id};\n\
             INSERT INTO t VALUES ({id} + 1, '', repeat('ü', 100));\n\
             INSERT INTO other VALUES ({id}, repeat('z', 9000000));\nCOMMIT"
        ));
        let mut client = db.client();
        client.query_drop(if mode.is_empty() { "DO 1" } else { &mode[..mode.len() - 2] }).unwrap();
        // Bytes that do not get smaller, so that the packed event takes several packets too.
        client.query_drop("BEGIN").unwrap();
        for i in 2..6 {
            let random: Vec<_> = (0..80).map(|_| "random_bytes(1000)").collect();
            let random = random.join(", ");
            let sql =
                format!("INSERT INTO t VALUES ({id} + {i}, repeat(concat({random}), 1), NULL)");
            for part in 0..30 {
                client
                    .query_drop(sql.replace(
                        &format!("({id} + {i}"),
                        &format!("({id} * 10000 + {i} * 1000 + {part}"),
                    ))
                    .unwrap();
            }
        }
        client.query_drop("SAVEPOINT a").unwrap();
        client.query_drop(format!("DELETE FROM t WHERE id = {id}")).unwrap();
        client.query_drop("ROLLBACK TO a").unwrap();
        client.query_drop("COMMIT").unwrap();
        assert_eq!(copy.read(None).unwrap().len(), 3 + 120);
        copy.check(mode);
    }
}

/// Everything that a user needs is named before the first load, not after it.
#[test]
fn what_is_missing_is_said_first() {
    let _shared = shared();
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY);\nCREATE TABLE bare (id int);\nCREATE VIEW v AS SELECT * FROM t;\n\
         CREATE TABLE child (id int PRIMARY KEY, t int, FOREIGN KEY (t) REFERENCES t (id) ON UPDATE CASCADE)",
    );
    let resume = |config: &Value| -> BTreeMap<String, Resume> {
        let source = connector(Role::Source, config);
        discover(&source).unwrap().into_iter().map(|s| (s.id.name, s.resume)).collect()
    };
    let all = resume(&db.settings());
    assert_eq!(all["t"].refused, None);
    let note = all["t"].note.as_deref().unwrap();
    assert!(note.contains("the server keeps its log"), "{note}");
    for (table, words) in [
        ("bare", "nothing identifies its rows"),
        ("v", "it is a view"),
        ("child", "ON DELETE RESTRICT"),
    ] {
        if table == "child" && logs_cascades() {
            continue;
        }
        let why = all[table].refused.as_deref().unwrap_or_default();
        assert!(why.contains(words), "{table}: {why}");
        let e = Follower::new(&db, table).read(None).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words), "{table}: {e}");
    }
    let mut filtered = db.settings();
    filtered["where"] = json!("id > 0");
    let e = Follower::with(filtered, "t").read(None).unwrap_err();
    assert!(e.message.contains("`where` cannot be used"), "{e}");

    let user = format!("{}_u", db.name);
    db.run(&format!(
        "CREATE USER '{user}' IDENTIFIED BY 'pw';\nGRANT SELECT ON {}.* TO '{user}'",
        db.name
    ));
    let (host, port, ..) = address();
    let config = json!({"url": format!("mysql://{user}:pw@{host}:{port}/{}", db.name)});
    let monitor = if is_maria() { "BINLOG MONITOR" } else { "REPLICATION CLIENT" };
    for right in [monitor, "REPLICATION SLAVE", "LOCK TABLES"] {
        let why = resume(&config)["t"].refused.clone().unwrap_or_default();
        assert!(why.contains(&format!("GRANT {right} ")), "{right}: {why}");
        assert!(!why.contains("pw"), "{why}");
        let e = Follower::with(config.clone(), "t").read(None).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(&format!("GRANT {right} ")), "{right}: {e}");
        let on = if right == "LOCK TABLES" { format!("{}.*", db.name) } else { "*.*".into() };
        db.run(&format!("GRANT {right} ON {on} TO '{user}'"));
    }
    assert_eq!(resume(&config)["t"].refused, None);
    let mut copy = Follower::with(config, "t");
    copy.read(None).unwrap();
    db.run("INSERT INTO t VALUES (1)");
    assert_eq!(copy.read(None).unwrap().len(), 1);
    db.run(&format!("DROP USER '{user}'"));
}

/// A position is only good for the log that it was made of, or for a server that has the same
/// transactions.
#[test]
fn another_server_is_only_followed_by_transaction_ids() {
    let _shared = shared();
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY);\nINSERT INTO t VALUES (1)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    db.run("INSERT INTO t VALUES (2)");
    copy.read(None).unwrap();
    db.run("INSERT INTO t VALUES (3);\nINSERT INTO t VALUES (4)");
    let position = copy.position.clone().unwrap();
    assert!(position["gtid"].is_object(), "the test server needs GTIDs: {position}");
    let with = |change: &dyn Fn(&mut Value)| {
        let mut other = Follower::new(&db, "t");
        (other.position, other.rows) = (copy.position.clone(), copy.rows.clone());
        change(other.position.as_mut().unwrap());
        other
    };
    // As if it was written by the server that this one replaced.
    let elsewhere = |p: &mut Value| {
        p["server"] = "another".into();
        p["place"] = json!({"file": "other-bin.000007", "offset": 123});
        p["last"] = json!([4, 5]);
    };
    let mut other = with(&elsewhere);
    assert_eq!(other.read(None).unwrap().len(), 2);
    other.check("another server");
    assert_ne!(other.position.as_ref().unwrap()["server"], "another");
    assert!(other.read(None).unwrap().is_empty());
    // In steps, of which the first may stop anywhere.
    let mut other = with(&elsewhere);
    while {
        other.read(Some(1)).unwrap();
        other.more
    } {}
    other.check("steps");

    let lost = |change: &dyn Fn(&mut Value), words: &str| {
        let why = with(change).lost();
        assert!(why.contains(words), "{words}: {why}");
    };
    lost(&|p| (elsewhere(p), p["gtid"] = Value::Null).1, "without global transaction ids");
    lost(&|p| (elsewhere(p), p["prepared"] = json!({"file": "a.1", "offset": 4})).1, "XA PREPARE");
    lost(&|p| p["stamp"] = 5.into(), "another binary log than before");
    lost(&|p| p["last"][1] = 5.into(), "another binary log than before");
    lost(&|p| p["place"]["offset"] = 4_000_000_000u64.into(), "");
    lost(&|p| p["place"]["file"] = "gone.000001".into(), "");
    lost(&|p| *p = json!({"lsn": 5}), "not written by this connector");
    // Transactions that this server does not have yet, if it ever will.
    let ahead =
        if is_maria() { "0-1-99999999999" } else { "11111111-1111-1111-1111-111111111111:1-5" };
    let kind = if is_maria() { "mariadb" } else { "mysql" };
    let e = with(&|p| (elsewhere(p), p["gtid"][kind] = ahead.into()).1).read(None).unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    assert!(e.message.contains("caught up"), "{e}");
}

/// MySQL 9.6 and newer log what a foreign key does to other tables.
fn logs_cascades() -> bool {
    !is_maria() && version().1 >= (9, 6)
}

#[test]
fn what_foreign_keys_do_is_followed_if_the_server_logs_it() {
    if !logs_cascades() {
        return;
    }
    let _shared = shared();
    let db = Database::new();
    db.run(
        "CREATE TABLE p (id int PRIMARY KEY);\nCREATE TABLE t (id int PRIMARY KEY, p int, q int, \
         FOREIGN KEY (p) REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE, \
         FOREIGN KEY (q) REFERENCES p (id) ON DELETE SET NULL);\n\
         INSERT INTO p VALUES (1), (2), (3), (4);\nINSERT INTO t VALUES (1, 1, 4), (2, 2, 4), (3, 3, 4)",
    );
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    db.run("DELETE FROM p WHERE id = 1;\nUPDATE p SET id = 20 WHERE id = 2;\nDELETE FROM p WHERE id = 4");
    assert!(!copy.read(None).unwrap().is_empty());
    assert_eq!(copy.rows.len(), 2);
    copy.check("cascades");
}

/// A deleted row only has its key, so it is never a bad one.
#[test]
fn bad_rows_of_the_log_are_kept_and_the_others_go_on() {
    let _shared = shared();
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, d date, v varchar(9));\nINSERT INTO t VALUES (1, NULL, 'a')");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    db.run(
        "SET sql_mode = '';\nINSERT INTO t VALUES (2, '0000-00-00', 'b'), (3, '2024-01-01', 'c');\n\
         UPDATE t SET d = '2024-02-00' WHERE id = 1;\nDELETE FROM t WHERE id = 2",
    );
    let e = copy.read(None).unwrap_err();
    assert_eq!(e.class, ErrorClass::BadRows, "{e}");
    assert!(e.message.contains("0000-00-00"), "{e}");

    let source = connector(Role::Source, &db.settings());
    let mode = ReadMode::Resume { position: copy.position.clone(), max_rows: None };
    open(&source, &["t"], None, mode).unwrap();
    let plan = plan(&source, 0, ReadSpec { max_rejected: 10, ..spec(1) }).unwrap();
    let (rows, rejected) = read(&source, 0, &plan).unwrap();
    let ids: Vec<_> = rows.iter().map(|r| (r[0].clone(), r[3].clone())).collect();
    assert_eq!(ids, [(Cell::Int(3), Cell::Bool(false)), (Cell::Int(2), Cell::Bool(true))]);
    assert_eq!(rejected.samples.len(), 2, "{rejected:?}");
    assert!(rejected.samples.iter().all(|s| s.contains("column \"d\"")), "{rejected:?}");
}

#[test]
fn a_read_of_the_log_that_is_cancelled_ends_soon() {
    let _shared = shared();
    let db = Database::new();
    db.run("CREATE TABLE t (id int AUTO_INCREMENT PRIMARY KEY, v varchar(200))");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    db.run("INSERT INTO t (v) VALUES (repeat('x', 200))");
    let mut client = db.client();
    for _ in 0..19 {
        client.query_drop("INSERT INTO t (v) SELECT v FROM t").unwrap();
    }
    let source = connector(Role::Source, &db.settings());
    let mode = ReadMode::Resume { position: copy.position.clone(), max_rows: None };
    let ended = std::thread::scope(|scope| {
        let read = scope.spawn(|| open(&source, &["t"], None, mode).map(drop));
        std::thread::sleep(Duration::from_millis(50));
        let start = std::time::Instant::now();
        source.call(Request::Cancel).unwrap();
        read.join().unwrap().expect_err("it was cancelled");
        start.elapsed()
    });
    assert!(ended < Duration::from_secs(2), "{ended:?}");
}

/// With a real replica of the test server, whose URL `ELVER_TEST_REPLICA` names: the copy goes back
/// and forth between the two while somebody writes.
#[test]
fn a_replica_takes_over() {
    let Ok(replica) = std::env::var("ELVER_TEST_REPLICA") else { return };
    let _shared = shared();
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, v int);\nINSERT INTO t VALUES (-1, 0)");
    let there = json!({ "url": format!("{}/{}", replica.trim_end_matches('/'), db.name) });
    let stop = AtomicBool::new(false);
    let mut moves = 0;
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let (mut client, mut random) = (db.client(), Random(7));
            while !stop.load(Relaxed) {
                let (id, v) = (random.below(500), random.below(1000));
                client.query_drop("BEGIN").unwrap();
                client.query_drop(format!("REPLACE INTO t VALUES ({id}, {v})")).unwrap();
                client.query_drop(format!("DELETE FROM t WHERE id = {}", id / 2)).unwrap();
                client.query_drop("COMMIT").unwrap();
            }
        });
        // Also if something here fails.
        let _stop = Stop(&stop);
        let mut copy = Follower::new(&db, "t");
        for round in 0..60 {
            let max_rows = [None, Some(1), Some(50)][round % 3];
            match copy.read(max_rows) {
                Ok(_) => moves += 1,
                // It lacks what was read from the other one.
                Err(e) if e.message.contains("caught up") => {}
                // The table did not arrive yet.
                Err(e) if copy.position.is_none() => println!("{e}"),
                Err(e) => panic!("round {round}: {e}"),
            }
            copy.config = if round % 2 == 0 { there.clone() } else { db.settings() };
            std::thread::sleep(Duration::from_millis(20));
        }
        stop.store(true, Relaxed);
        std::thread::sleep(Duration::from_secs(2));
        for config in [there, db.settings()] {
            copy.config = config;
            while {
                copy.read(None).unwrap();
                copy.more
            } {}
            copy.check("the end");
        }
    });
    assert!(moves > 30, "{moves}");
}

/// Sets something for the whole server, and back at the end of the test.
struct Global(String);

impl Global {
    fn set(name: &str, value: &str) -> Self {
        let mut client = connect(None);
        let old: String = client.query_first(format!("SELECT @@global.{name}")).unwrap().unwrap();
        client.query_drop(format!("SET GLOBAL {name} = {value}")).unwrap();
        let old = if old.parse::<u64>().is_ok() { old } else { format!("'{old}'") };
        Self(format!("SET GLOBAL {name} = {old}"))
    }
}

impl Drop for Global {
    fn drop(&mut self) {
        connect(None).query_drop(&self.0).unwrap();
    }
}

#[test]
fn settings_of_the_server_are_checked() {
    let _alone = alone();
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, v int)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    let resume = || {
        let source = connector(Role::Source, &db.settings());
        discover(&source).unwrap().remove(0).resume
    };
    for (name, value, words) in [
        ("binlog_format", "'MIXED'", "needs binlog_format = ROW, and this server has MIXED"),
        ("binlog_row_image", "'MINIMAL'", "needs binlog_row_image = FULL"),
    ] {
        let _global = Global::set(name, value);
        for e in [copy.read(None).unwrap_err(), Follower::new(&db, "t").read(None).unwrap_err()] {
            assert_eq!(e.class, ErrorClass::Config, "{e}");
            assert!(e.message.contains(words) && e.message.contains("SET GLOBAL"), "{e}");
        }
        assert!(resume().refused.unwrap().contains(words));
    }
    if version().1 >= (10, 6) || !is_maria() {
        for (value, words) in [(3600, "for 60 minutes"), (86_400, "for 24 hours"), (0, "until")] {
            let _global = Global::set("binlog_expire_logs_seconds", &value.to_string());
            let note = resume().note.unwrap();
            assert!(note.contains(words), "{note}");
        }
    }
    copy.read(None).unwrap();
    // A session with its own settings is only found out in the log, and touches everybody.
    db.run("CREATE TABLE other (id int PRIMARY KEY);\nSET binlog_format = 'STATEMENT';\nINSERT INTO other VALUES (1)");
    let why = copy.lost();
    assert!(why.contains("logged without its rows") && why.contains("other"), "{why}");
}

/// The server may write its log in other ways without anybody noticing.
#[test]
fn the_log_may_have_other_forms() {
    let _alone = alone();
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, v int, w varchar(9));\nINSERT INTO t VALUES (1, 1, 'a')");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    let mut settings = vec![
        ("binlog_checksum", "'NONE'"),
        ("binlog_row_metadata", "'FULL'"),
        ("binlog_checksum", "'NONE'"),
        ("binlog_checksum", "'CRC32'"),
    ];
    if is_maria() {
        settings.push(("binlog_annotate_row_events", "OFF"));
        settings.push(("log_bin_compress", "ON"));
        if version().1 >= (11, 4) {
            settings.push(("binlog_row_image", "'FULL_NODUP'"));
        }
        if version().1 >= (10, 8) {
            settings.push(("binlog_alter_two_phase", "ON"));
        }
    } else {
        settings.push(("binlog_rows_query_log_events", "ON"));
        settings.push(("binlog_transaction_compression", "ON"));
    }
    for (n, (name, value)) in settings.into_iter().enumerate() {
        let what = format!("{name} = {value}");
        let _global = Global::set(name, value);
        let id = 10 * n + 10;
        db.run(&format!(
            "INSERT INTO t VALUES ({id}, 1, 'b');\nALTER TABLE t ADD x{n} int AFTER id;\n\
             INSERT INTO t (id, x{n}, v) VALUES ({id} + 1, 5, 6);\nALTER TABLE t MODIFY w text;\n\
             ALTER TABLE t DROP x{n};\nALTER TABLE t ADD CHECK (v > 0);\nUPDATE t SET v = v + 1, w = concat('c', id);\n\
             UPDATE t SET id = id + 2 WHERE id = {id};\nDELETE FROM t WHERE id = {id} + 1;\n\
             ALTER TABLE t MODIFY w varchar(9)"
        ));
        // Text that got shorter types may have been cut.
        let why = copy.lost();
        assert!(why.contains("several times") || why.contains("had the type"), "{what}: {why}");
        copy = Follower::new(&db, "t");
        copy.read(None).unwrap();
        db.run(&format!(
            "INSERT INTO t VALUES ({id}, 1, 'b');\nALTER TABLE t ADD x{n} int AFTER id;\n\
             INSERT INTO t (id, x{n}, v) VALUES ({id} + 1, 5, 6);\nALTER TABLE t DROP x{n};\n\
             UPDATE t SET v = v + 1 WHERE id = 1;\nUPDATE t SET id = id + 3 WHERE id = {id};\n\
             DELETE FROM t WHERE id = {id} + 1"
        ));
        assert_eq!(copy.read(None).unwrap_or_else(|e| panic!("{what}: {e}")).len(), 6, "{what}");
        copy.check(&what);
        assert!(copy.read(None).unwrap().is_empty());
    }
}

#[test]
fn a_log_that_is_gone_is_noticed() {
    let _alone = alone();
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    db.run("INSERT INTO t VALUES (1);\nFLUSH BINARY LOGS;\nINSERT INTO t VALUES (2);\nFLUSH BINARY LOGS;\nINSERT INTO t VALUES (3)");
    // Over the ends of files.
    let mut early = Follower::new(&db, "t");
    early.position = copy.position.clone();
    assert_eq!(early.read(None).unwrap().len(), 3);
    let end = early.position.as_ref().unwrap()["place"]["file"].as_str().unwrap().to_string();
    let sql = format!("PURGE BINARY LOGS TO '{end}'");
    for i in 0.. {
        db.run(&sql);
        // Somebody who still reads a file keeps it for a moment.
        let logs = db.column("SHOW BINARY LOGS");
        if logs.len() == 1 {
            break;
        }
        assert!(i < 100, "{logs:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
    copy.lost();
    db.run("INSERT INTO t VALUES (4)");
    assert_eq!(early.read(None).unwrap().len(), 1);
    // By transaction ids too.
    let mut other = Follower::new(&db, "t");
    other.position = copy.position.clone();
    other.position.as_mut().unwrap()["server"] = "another".into();
    other.lost();

    let old = !is_maria() && version().1 >= (8, 2);
    let reset = if old { "RESET BINARY LOGS AND GTIDS" } else { "RESET MASTER" };
    for more in [0, 3000] {
        let mut copy = Follower::new(&db, "t");
        copy.read(None).unwrap();
        db.run("INSERT INTO t VALUES (100);\nDELETE FROM t WHERE id = 100");
        copy.read(None).unwrap();
        // The stamp of a file has seconds only.
        std::thread::sleep(Duration::from_millis(1100));
        db.run(reset);
        let mut client = db.client();
        for _ in 0..more {
            client.query_drop("INSERT INTO t VALUES (200)").unwrap();
            client.query_drop("DELETE FROM t WHERE id = 200").unwrap();
        }
        copy.lost();
    }
}

/// Transactions with a tag in their id, and those without one.
#[test]
fn ids_of_every_kind_are_kept() {
    let _alone = alone();
    if is_maria() {
        // Several domains, which a server may write one after the other or mixed.
        let db = Database::new();
        db.run("CREATE TABLE t (id int PRIMARY KEY)");
        let mut copy = Follower::new(&db, "t");
        copy.read(None).unwrap();
        db.run("SET gtid_domain_id = 7;\nINSERT INTO t VALUES (1);\nSET server_id = 55;\nINSERT INTO t VALUES (2);\nSET gtid_domain_id = 0;\nINSERT INTO t VALUES (3)");
        copy.read(None).unwrap();
        db.run("INSERT INTO t VALUES (4)");
        let state = db.value("SELECT @@gtid_binlog_pos").unwrap();
        copy.read(None).unwrap();
        let gtid = copy.position.as_ref().unwrap()["gtid"]["mariadb"].as_str().unwrap().to_string();
        let sorted = |text: &str| {
            let mut all: Vec<_> = text.split(',').map(str::to_string).collect();
            all.sort();
            all
        };
        assert_eq!(sorted(&gtid), sorted(&state));
        db.run("INSERT INTO t VALUES (5)");
        copy.position.as_mut().unwrap()["server"] = "another".into();
        assert_eq!(copy.read(None).unwrap().len(), 1);
        return;
    }
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    let gtid = |copy: &Follower| copy.position.as_ref().unwrap()["gtid"].clone();
    let same = |copy: &Follower| {
        let ours = gtid(copy)["mysql"].as_str().unwrap().to_string();
        let sql = format!(
            "SELECT GTID_SUBSET('{ours}', @@global.gtid_executed) \
                 AND GTID_SUBSET(@@global.gtid_executed, '{ours}')"
        );
        assert_eq!(db.value(&sql).as_deref(), Some("1"), "{ours}");
    };
    if version().1 >= (8, 4) {
        db.run("SET gtid_next = 'AUTOMATIC:tag_one';\nINSERT INTO t VALUES (1);\nINSERT INTO t VALUES (2)");
        copy.read(None).unwrap();
        same(&copy);
        db.run("INSERT INTO t VALUES (3)");
        copy.position.as_mut().unwrap()["server"] = "another".into();
        assert_eq!(copy.read(None).unwrap().len(), 1);
        same(&copy);
    }
    {
        let _global = Global::set("gtid_mode", "ON_PERMISSIVE");
        db.run("SET gtid_next = 'ANONYMOUS';\nINSERT INTO t VALUES (10)");
        assert_eq!(copy.read(None).unwrap().len(), 1);
        assert_eq!(gtid(&copy), Value::Null);
        copy.position.as_mut().unwrap()["server"] = "another".into();
        assert!(copy.lost().contains("gtid_mode = ON"));
        copy = Follower::new(&db, "t");
        copy.read(None).unwrap();
        assert_eq!(gtid(&copy), Value::Null);
    }
    db.run("INSERT INTO t VALUES (11)");
    assert_eq!(copy.read(None).unwrap().len(), 1);
    same(&copy);
}

/// Changes within documents, which the log may have without the rest of them.
#[test]
fn parts_of_json_documents() {
    let _shared = shared();
    if is_maria() {
        return;
    }
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, n int, j json, k json) CHARACTER SET utf8mb4");
    let mut client = db.client();
    client.query_drop("SET binlog_row_value_options = 'PARTIAL_JSON'").unwrap();
    let long = "x".repeat(500);
    for id in 0..5 {
        let doc = format!(
            "{{\"a\":[1,\"{long}\",{{\"b\":2}}],\"c\":{{\"d\":[],\"é \\\"q\":1.5}},\"n\":null}}"
        );
        client
            .query_drop(format!("INSERT INTO t VALUES ({id}, 0, '{doc}', '[{doc},{doc}]')"))
            .unwrap();
    }
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    let mut random = Random(362_436_069);
    let paths = [
        "$.a[0]",
        "$.a[1]",
        "$.a[2].b",
        "$.a[3]",
        "$.a[last]",
        "$.a[last-1]",
        "$[last].a[last-3]",
        "$.c.d",
        "$.c.d[1]",
        "$.c",
        "$.e",
        "$.c.\"é \\\"q\"",
        "$.n",
        "$.zz.y",
        "$.a",
    ];
    let values = [
        "1",
        "-70000",
        "1.25",
        "'text'",
        "NULL",
        "CAST('[1,{\"b\":3}]' AS JSON)",
        "TRUE",
        "CAST('{\"b\":[5]}' AS JSON)",
        "18446744073709551615",
        "CAST('2024-01-02' AS DATE)",
        "repeat('y', 300)",
    ];
    for round in 0..100 {
        for _ in 0..10 {
            let id = random.below(5);
            let change = |random: &mut Random, column: &str, prefix: &str| {
                let mut out = column.to_string();
                for _ in 0..=random.below(3) {
                    let path =
                        paths[random.below(paths.len() as u64) as usize].replacen('$', prefix, 1);
                    let value = values[random.below(11) as usize];
                    out = match random.below(4) {
                        0 | 1 => format!("JSON_SET({out}, '{path}', {value})"),
                        2 => format!("JSON_REPLACE({out}, '{path}', {value})"),
                        _ => format!("JSON_REMOVE({out}, '{path}')"),
                    };
                }
                format!("{column} = {out}")
            };
            let mut set = vec!["n = n + 1".to_string()];
            if random.below(3) > 0 {
                set.push(change(&mut random, "j", "$"));
            }
            if random.below(2) > 0 {
                set.push(change(&mut random, "k", "$[1]"));
            }
            let sql = format!("UPDATE t SET {} WHERE id = {id}", set.join(", "));
            client.query_drop(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        copy.read(None).unwrap();
        copy.check(&format!("round {round}"));
    }
}
