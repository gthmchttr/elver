use super::*;
use crate::binlog::unpack;
use crate::wire::Version;
use serde_json::json;

/// Logs that `tests/logs/*.sql` left on servers that ran nothing else.
const MYSQL: (&[u8], &str) = (include_bytes!("../../tests/logs/mysql.binlog"), "8.4.0");
const MARIA: (&[u8], &str) = (include_bytes!("../../tests/logs/mariadb.binlog"), "11.4.0-MariaDB");

/// The parts of a type, and then what else is known about the column.
fn column(name: &str, ty: &str, charset: Option<&str>) -> Column {
    let number = |i: usize| -> Option<u32> {
        ty.split_once('(')?.1.trim_end_matches([')', ' ']).split(',').nth(i)?.trim().parse().ok()
    };
    let kind = ty.split(['(', ' ']).next().unwrap();
    let mut column = json!({ "name": name, "kind": kind, "ty": ty, "nullable": true });
    match kind {
        "decimal" => (column["precision"], column["scale"]) = (json!(number(0)), json!(number(1))),
        "time" | "datetime" | "timestamp" => column["fraction"] = json!(number(0).unwrap_or(0)),
        _ => {}
    }
    column["charset"] = json!(charset);
    serde_json::from_value(column).unwrap()
}

fn table(name: &str, columns: &[(&str, &str, Option<&str>)]) -> Tracked {
    Tracked {
        database: "s".into(),
        name: name.into(),
        key: vec!["id".into()],
        columns: columns.iter().map(|(name, ty, set)| column(name, ty, *set)).collect(),
        hidden: 0,
        has_history: false,
        has_undo: true,
    }
}

fn tables(is_maria: bool) -> Vec<Tracked> {
    const UTF8: Option<&str> = Some("utf8mb4");
    let json = if is_maria { ("j", "longtext", UTF8) } else { ("j", "json", None) };
    let mut all = vec![
        table(
            "t",
            &[
                ("id", "int", None),
                ("i1", "tinyint", None),
                ("i2", "smallint unsigned", None),
                ("i3", "mediumint", None),
                ("i8", "bigint unsigned", None),
                ("d", "decimal(20,5)", None),
                ("f", "float", None),
                ("g", "double", None),
                ("b", "bit(11)", None),
                ("y", "year", None),
                ("da", "date", None),
                ("ti", "time(3)", None),
                ("dt", "datetime(6)", None),
                ("ts", "timestamp(1)", None),
                ("c", "char(5)", UTF8),
                ("v", "varchar(300)", Some("latin1")),
                ("x", "text", UTF8),
                ("bi", "binary(4)", None),
                ("bl", "blob", None),
                ("e", "enum('one','two')", UTF8),
                ("s", "set('a','b','c')", UTF8),
                json,
                ("p", "point", None),
            ],
        ),
        table("u", &[("id", "int", None), ("v", "varchar(10)", UTF8)]),
    ];
    if is_maria {
        let columns = [
            ("id", "uuid", None),
            ("a", "inet4", None),
            ("c", "varchar(200)", UTF8),
            ("d", "text", UTF8),
        ];
        all.push(table("m", &columns));
    }
    all
}

/// The events of a file, each without its checksum. The tables were there already.
fn events(file: &[u8]) -> Vec<(u64, Vec<u8>)> {
    let (mut at, mut events) = (4, vec![]);
    while at < file.len() {
        let size = u32::from_le_bytes(file[at + 9..at + 13].try_into().unwrap()) as usize;
        let event = &file[at..at + size - 4];
        if memchr::memmem::find(event, b"CREATE TABLE").is_none() {
            events.push((at as u64, event.to_vec()));
        }
        at += size;
    }
    events
}

/// Every value in every row that comes out, as text.
fn read(
    tables: &[Tracked],
    events: &[(u64, Vec<u8>)],
    server: &str,
    mut take: impl FnMut(&str, bool, i64, Vec<String>),
) -> Result<()> {
    let server = Version::read(server).unwrap();
    let mut log = Log::new(tables, 0, None, vec![], false)?;
    for (offset, bytes) in events {
        let place = Place { file: "log.1".into(), offset: *offset };
        let (head, body) = bytes.split_at_checked(19).ok_or_else(garbled)?;
        let event = Event {
            kind: head[4],
            server: 1,
            flags: u16::from_le_bytes([head[17], head[18]]),
            body,
        };
        match event.kind {
            kind::ROTATE => {}
            kind::PAYLOAD => unpack(&mut &*body, &mut |event| log.event(&place, &event))?,
            _ => log.event(&place, &event)?,
        }
    }
    for (stream, table) in tables.iter().enumerate() {
        let mut now = table.clone();
        if table.name == "u" {
            now.columns.insert(1, column("w", "int", None));
        }
        let mut lanes = HashMap::new();
        for (i, version) in log.versions.iter().enumerate().filter(|(_, v)| v.stream == stream) {
            let columns = columns_of(version, table, &now, &log.touched[stream])?;
            let place = |c: &Column| -> Result<Option<(usize, Values)>> {
                let Some(at) = columns.iter().position(|o| o.name == c.name) else {
                    return Ok(None);
                };
                let ty = if c.kind == "decimal" { T::Float64 } else { T::Text };
                let stored = version.map.columns[at];
                Ok(Some((at, Values::new(c, &ty, stored, server).ok_or_else(garbled)?)))
            };
            let places = now.columns.iter().map(place).collect::<Result<_>>()?;
            let stored = version.map.columns.clone();
            lanes.insert(i, Lane { stored, places, key: vec![0], end: None });
        }
        let mut scratch = Scratch::default();
        log.spools[stream].each(0, |record| {
            each(&lanes, record, &mut |row| {
                let mut values = vec![];
                for (i, column) in now.columns.iter().enumerate() {
                    values.push(match row.value(i, &mut scratch)? {
                        None => "-".to_string(),
                        Some((_, Raw::Bytes(v))) => match std::str::from_utf8(v) {
                            Ok(text) if !text.contains('\0') => text.into(),
                            _ => v.escape_ascii().to_string(),
                        },
                        Some((_, Raw::Float(v))) => format!("{v:e}"),
                        Some((_, Raw::Double(v))) => format!("{v:e}"),
                        Some(_) => panic!("{} is no text", column.name),
                    });
                }
                take(&table.name, row.deleted, row.sequence, values);
                Ok(())
            })
        })?;
    }
    Ok(())
}

#[test]
fn logs_of_both_servers_give_the_values_that_were_written() {
    for (file, server) in [MYSQL, MARIA] {
        let is_maria = server.contains("Maria");
        let (mut rows, mut last) = (vec![], (String::new(), 0));
        read(&tables(is_maria), &events(file), server, |table, deleted, sequence, values| {
            if last.0 == table {
                assert!(sequence > last.1, "{table}: {sequence} after {}", last.1);
            }
            last = (table.to_string(), sequence);
            let sign = if deleted { "-" } else { "+" };
            rows.push(format!("{sign}{table} {}", values.join("|")));
        })
        .unwrap();
        let same = "65535|-8388608|18446744073709551615|-123456789012345.00001|1.5e0|-2.5e300|1025";
        let first = "1901|1000-01-01|-838:59:59.000";
        let then = "0000|0000-00-00|-00:00:00.001";
        let moments = "9999-12-31 23:59:59.999999|1970-01-01 00:00:01.5";
        let (short, long) = ("é€", "é".repeat(260));
        let old = r#"{"a": [1, "b", null, true, 2.5], "bb": {"c": -70000}}"#;
        let new = r#"{"a": ["b", null, true, 2.5], "bb": {"c": "new"}}"#;
        let t = |number: i32, days: &str, text: &str, json: &str| {
            format!(
                "+t 1|{number}|{same}|{days}|{moments}|x|{text}|text|01000000|00FF|two|a,c|{json}\
                 |\\x00\\x00\\x00\\x00\\x01\\x01\\x00\\x00\\x00\\x00\\x00\\x00\\x00\\x00\\x00\\xf0?\\x00\\x00\\x00\\x00\\x00\\x00\\x00@"
            )
        };
        let empty = "|-".repeat(22);
        let mut expected = vec![
            t(-128, first, short, old),
            format!("+t 2{empty}"),
            t(127, then, &long, old),
            format!("-t 2{empty}"),
            format!("+t 3{empty}"),
        ];
        if !is_maria {
            expected.push(t(127, then, &long, new));
        }
        let y = "y".repeat(10);
        expected.extend(["1|-|a", "2|-|b", "4|-|d", "1|7|z", "5|5|e"].map(|r| format!("+u {r}")));
        expected.extend(["1|7", "2|7", "4|7", "5|5"].map(|r| format!("+u {r}|{y}")));
        if is_maria {
            let c = "c".repeat(200);
            expected.push(format!("+m 123e4567-e89b-12d3-a456-426655440000|1.2.3.4|{c}|d"));
        }
        assert_eq!(rows, expected);
    }
}

#[test]
fn damaged_logs_end_in_an_error_at_worst() {
    let rounds = std::env::var("ELVER_DAMAGE_ROUNDS").map_or(4000, |n| n.parse().unwrap());
    let mut random = 42u64;
    let mut below = |n: usize| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random % n as u64) as usize
    };
    for (file, server) in [MYSQL, MARIA] {
        let (tables, events) = (tables(server.contains("Maria")), events(file));
        let mut refused = 0;
        for round in 0..rounds {
            let mut events = events.clone();
            let at = below(events.len());
            match below(8) {
                0 => _ = events.remove(at),
                1 => {
                    let other = below(events.len());
                    events.swap(at, other);
                }
                2 => {
                    let length = events[at].1.len();
                    events[at].1.truncate(below(length));
                }
                _ => {
                    for _ in 0..=below(3) {
                        let event = &mut events[at].1;
                        // Not the time and the size.
                        let i = if below(9) == 0 { 4 } else { 19 + below(event.len() - 19) };
                        event[i] = [below(256) as u8, 0, 0xff, 0x7f, 0x80, event[i] ^ 1][below(6)];
                    }
                }
            }
            let done = std::panic::catch_unwind(|| read(&tables, &events, server, |_, _, _, _| {}));
            refused += u32::from(done.unwrap_or_else(|_| panic!("round {round}")).is_err());
        }
        assert!(refused > rounds / 4, "{refused}");
    }
}

/// The events of transactions that do something with a prepared one.
fn decisions(log: &mut Log, statements: &[&str]) -> Result<()> {
    for (i, sql) in statements.iter().enumerate() {
        let place = Place { file: "log.1".into(), offset: 1000 + i as u64 };
        let gtid = [&(i as u64 + 1).to_le_bytes()[..], &[0; 11]].concat();
        let event = |kind, body| Event { kind, server: 1, flags: 0, body };
        log.event(&place, &event(kind::MARIA_GTID, &gtid))?;
        // An empty session, a database without a name, and no variables.
        let query = [&[0; 13][..], &[0], sql.as_bytes()].concat();
        log.event(&place, &event(kind::QUERY, &query))?;
    }
    Ok(())
}

#[test]
fn what_a_dying_server_decided_twice_is_noticed() {
    let tables = tables(true);
    let decided = |names: &[(&str, bool)]| -> Vec<Decided> {
        let one = |(xid, counts): &(&str, bool)| {
            let xid = ddl::xid_of(1, xid.as_bytes(), b"");
            Decided { xid: xid.iter().map(|b| format!("{b:02x}")).collect(), counts: *counts }
        };
        names.iter().map(one).collect()
    };
    let before = decided(&[("a", true), ("b", false)]);
    let log = |sql: &[&str]| {
        let mut log = Log::new(&tables, 0, None, before.clone(), false)?;
        decisions(&mut log, sql).map(|()| log.decided())
    };
    // Once more the same, and one that nobody follows.
    let [a, b] = ["61", "62"];
    let same = [format!("XA COMMIT X'{a}',X'',1"), format!("XA ROLLBACK X'{b}',X'',1")];
    assert_eq!(log(&[&same[0], &same[1], "XA COMMIT X'63',X'',1"]).unwrap(), before);
    for other in [format!("XA ROLLBACK X'{a}',X'',1"), format!("XA COMMIT X'{b}',X'',1")] {
        let e = log(&[&other]).unwrap_err();
        assert_eq!(e.class, elver_sdk::ErrorClass::PositionLost, "{e}");
        assert!(e.message.contains("the server died while it ended"), "{e}");
    }

    // One that the server only logged is forgotten once it started again.
    let mut log = Log::new(&tables, 0, None, vec![], false).unwrap();
    let place = Place { file: "log.1".into(), offset: 4 };
    let waiting = |start: u64| Prepared {
        start: Place { offset: start, ..place.clone() },
        is_old: false,
        rows: 1,
        spools: vec![],
    };
    log.prepared.insert(b"lost".into(), waiting(10));
    log.prepared.insert(b"kept".into(), waiting(20));
    let start = |time: u32| [&[4, 0][..], &[0; 50], &time.to_le_bytes(), &[19]].concat();
    fn format(body: &[u8]) -> Event<'_> {
        Event { kind: kind::FORMAT, server: 1, flags: 0, body }
    }
    log.event(&place, &format(&start(0))).unwrap();
    log.forget(&[b"kept".into()]);
    assert_eq!(log.prepared().unwrap().offset, 10);
    log.event(&place, &format(&start(1))).unwrap();
    log.prepared.insert(b"new".into(), waiting(30));
    log.forget(&[b"kept".into()]);
    assert_eq!(log.prepared.len(), 2);
    assert_eq!(log.prepared().unwrap().offset, 20);
}
