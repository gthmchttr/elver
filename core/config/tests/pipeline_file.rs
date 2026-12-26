use elver_config::{Error, Limit, Own, Pipeline, Profile, Read, Stream};
use elver_protocol::{StreamId, WriteMode};
use serde_json::json;

const ENDS: &str = "from: postgres\nto: duckdb\n";
const SECRET: &str = "s3cr3t-hunter2";

fn env(name: &str) -> Option<String> {
    let value = match name {
        "PG_URL" => "postgres://me:s3cr3t-hunter2@db/app",
        "SECRET" => SECRET,
        "PORT" => "5432",
        "ZEROS" => "007",
        "YES" => "true",
        "EMPTY" => "",
        "TRICKY" => "x, host: evil}\n- [",
        "SCHEMA" => "sales",
        "DOLLAR" => "${PORT}",
        _ => return None,
    };
    Some(value.into())
}

fn ok(text: &str) -> Pipeline {
    Pipeline::parse(text, "orders", env).unwrap_or_else(|e| panic!("{text}\n{e}"))
}

fn err(text: &str) -> Error {
    match Pipeline::parse(text, "orders", env) {
        Ok(p) => panic!("accepted:\n{text}\n{p:?}"),
        Err(e) => e,
    }
}

fn id(text: &str) -> StreamId {
    let (namespace, name) = match text.split_once('.') {
        Some((n, t)) => (Some(n.into()), t),
        None => (None, text),
    };
    StreamId { namespace, name: name.into() }
}

fn plain(source: &str) -> Stream {
    Stream {
        source: id(source),
        target: id(source),
        renamed: false,
        read: None,
        write: None,
        key: None,
        columns: None,
        max_rejected: Limit::NONE,
        errors: None,
        own: Own::default(),
    }
}

/// The settings of `from`, written as the inside of its braces.
fn settings(body: &str) -> serde_json::Value {
    ok(&format!("from: {{ x: {{ {body} }} }}\nto: duckdb\nstreams: [a]")).source.settings
}

fn streams(list: &str) -> Vec<Stream> {
    ok(&format!("{ENDS}streams: {list}")).streams
}

#[test]
fn the_smallest_file() {
    let p = ok("from: { postgres: { url: ${PG_URL} } }
to:   { duckdb: { path: warehouse.db } }
streams: [public.orders, public.customers]
");
    assert_eq!(p.name, "orders");
    assert_eq!(p.source.connector, "postgres");
    assert_eq!(p.source.settings, json!({"url": env("PG_URL").unwrap()}));
    assert_eq!(p.sink.connector, "duckdb");
    assert_eq!(p.sink.settings, json!({"path": "warehouse.db"}));
    assert_eq!(p.streams, [plain("public.orders"), plain("public.customers")]);
    assert_eq!(p.options, Default::default());
}

#[test]
fn every_option() {
    let p = ok("name: nightly
from:
  postgres:
    url: ${PG_URL}
    tables: [a, b]
    tls: { verify: true }
    nothing:
to: duckdb
settings:
  write: merge
  read: { cursor: updated_at }
  max_rejected: 5
  key: id
  profile: large
  parallelism: 8
  together: true
streams:
  - public.orders
  - public.customers:
      as: crm.people
      read: full
      write: replace
      key: [tenant, id]
      columns: [tenant, id, 2024]
      max_rejected: 0
  - public.events: { read: resume, write: append, columns: id }
");
    assert_eq!(p.name, "nightly");
    assert_eq!(
        p.source.settings,
        json!({"url": env("PG_URL").unwrap(), "tables": ["a", "b"],
               "tls": {"verify": true}, "nothing": null})
    );
    assert_eq!(p.sink.settings, json!({}));
    assert_eq!(p.options.profile, Profile::Large);
    assert_eq!(p.options.parallelism, Some(8));
    assert!(p.options.together);

    let [a, b, c] = &p.streams[..] else { panic!() };
    let cursor = Some(Read::Cursor { column: "updated_at".into() });
    assert_eq!(
        (&a.read, a.write, a.max_rejected),
        (&cursor, Some(WriteMode::Merge), Limit::Rows(5))
    );
    assert_eq!(a.key, Some(vec!["id".into()]));
    assert_eq!(b.target, id("crm.people"));
    assert_eq!(b.source, id("public.customers"));
    assert_eq!(
        (&b.read, b.write, b.max_rejected),
        (&Some(Read::Full), Some(WriteMode::Replace), Limit::NONE)
    );
    assert_eq!(b.key, Some(vec!["tenant".into(), "id".into()]));
    assert_eq!(b.columns, Some(vec!["tenant".into(), "id".into(), "2024".into()]));
    assert_eq!((&c.read, c.write), (&Some(Read::Resume), Some(WriteMode::Append)));
    assert_eq!(c.columns, Some(vec!["id".into()]));
}

#[test]
fn an_empty_option_means_not_set() {
    let p = ok(&format!(
        "{ENDS}name:\nsettings: {{ write: append, profile: }}\nstreams:\n  - a: {{ write: }}\n  - b:\n"
    ));
    assert_eq!(p.name, "orders");
    assert!(p.streams.iter().all(|s| s.write == Some(WriteMode::Append)));
}

#[test]
fn stream_names() {
    let id = |ns: Option<&str>, name: &str| StreamId {
        namespace: ns.map(Into::into),
        name: name.into(),
    };
    for (written, want) in [
        ("[orders]", id(None, "orders")),
        ("[a.b.c]", id(Some("a"), "b.c")),
        (r#"[public."odd.name"]"#, id(Some("public"), "odd.name")),
        (r#"['"odd.ns".t']"#, id(Some("odd.ns"), "t")),
        (r#"['"odd.name"']"#, id(None, "odd.name")),
        (r#"['"say ""hi""".t']"#, id(Some(r#"say "hi""#), "t")),
        ("[${SCHEMA}.orders]", id(Some("sales"), "orders")),
        ("all", id(None, "*")),
        ("[all]", id(None, "*")),
        (r#""*""#, id(None, "*")),
        (r#"["*"]"#, id(None, "*")),
        ("public.*", id(Some("public"), "*")),
        ("[public.*]", id(Some("public"), "*")),
        (r#"['"all"']"#, id(None, "all")),
        ("[1.5]", id(Some("1"), "5")),
    ] {
        let got = streams(written);
        assert_eq!((&got[0].source, &got[0].target), (&want, &want), "{written}");
    }
    assert_eq!(streams("\n  - ${SCHEMA}.a: { write: append }")[0].source, id(Some("sales"), "a"));
    // Options on a pattern apply to whatever it expands to.
    assert_eq!(streams(r#"[{ "*": { write: append } }]"#)[0].write, Some(WriteMode::Append));
}

#[test]
fn braces_need_no_quotes_and_values_cannot_add_structure() {
    for (body, want) in [
        ("a: ${PG_URL}", json!({"a": env("PG_URL").unwrap()})),
        ("a: ${TRICKY}, b: 1", json!({"a": env("TRICKY").unwrap(), "b": 1})),
        ("a: ${NO:-x, y: [z] # w}, b: 1", json!({"a": "x, y: [z] # w", "b": 1})),
        ("a: [${PORT}, ${SCHEMA}]", json!({"a": ["5432", "sales"]})),
        ("a: pre-${SCHEMA}-${PORT}", json!({"a": "pre-sales-5432"})),
        ("a: ${DOLLAR}", json!({"a": "${PORT}"})),
        ("a: $${PORT}", json!({"a": "${PORT}"})),
        ("a: pa$$word, b: pa$word, c: end$", json!({"a": "pa$word", "b": "pa$word", "c": "end$"})),
        ("a: ${NO:-fallback}, b: ${EMPTY:-full}", json!({"a": "fallback", "b": "full"})),
        ("a: ${NO:-}, b: ${EMPTY}, c: ${NO:-a$$b}", json!({"a": "", "b": "", "c": "a$b"})),
        ("a: ${SCHEMA:-other}", json!({"a": "sales"})),
    ] {
        assert_eq!(settings(body), want, "{body}");
    }
    // Block style, block scalars and comments.
    let p = ok("from:\n  x:\n    a: ${PORT} # ${NOT_SET}\n    b: |-\n      ${PORT}: {x}\nto: y\nstreams: [a]");
    assert_eq!(p.source.settings, json!({"a": "5432", "b": "5432: {x}"}));
}

/// The connector knows which settings are numbers. Guessing here would break numeric passwords.
#[test]
fn variables_are_text_and_options_still_accept_them() {
    for (body, want) in [("${PORT}", "5432"), ("${YES}", "true"), ("${ZEROS}", "007")] {
        assert_eq!(settings(&format!("a: {body}"))["a"], want, "{body}");
    }
    let p = ok("from: x\nto: y\nstreams: [{a: {max_rejected: '${PORT}'}}]\n\
                settings: {parallelism: ${NO:-8}, together: ${YES}}");
    assert_eq!((p.options.parallelism, p.options.together), (Some(8), true));
    assert_eq!(p.streams[0].max_rejected, Limit::Rows(5432));
}

#[test]
fn yaml_1_2_scalars() {
    for (written, want) in [
        ("no", json!("no")),
        ("yes", json!("yes")),
        ("on", json!("on")),
        ("True", json!(true)),
        ("010", json!(10)),
        ("0o10", json!(8)),
        ("0x1F", json!(31)),
        ("0b1", json!("0b1")),
        ("1_000", json!("1_000")),
        ("1:30", json!("1:30")),
        ("-7", json!(-7)),
        ("18446744073709551615", json!(u64::MAX)),
        ("99999999999999999999", json!("99999999999999999999")),
        ("1.5", json!(1.5)),
        ("1e3", json!(1000.0)),
        (".inf", json!(".inf")),
        ("nan", json!("nan")),
        ("~", json!(null)),
        ("'010'", json!("010")),
    ] {
        assert_eq!(settings(&format!("a: {written}"))["a"], want, "{written}");
    }
}

#[test]
fn each_mistake_has_its_message() {
    let ends = |rest: &str| format!("{ENDS}{rest}");
    let s = |list: &str| format!("{ENDS}streams: {list}");
    for (text, want) in [
        (String::new(), "needs from:, to: and streams:"),
        ("- a".into(), "needs from:, to: and streams:"),
        ("to: x\nstreams: [a]".into(), "missing from:"),
        ("from: x\nstreams: [a]".into(), "missing to:"),
        (ends(""), "missing streams:"),
        (ends("streams: [a]\nstreems: 1"), r#"unknown setting "streems", did you mean "streams"?"#),
        (ends("source: x"), r#"unknown setting "source", did you mean "from"?"#),
        (ends("zzz: x"), r#"unknown setting "zzz", expected one of: name, from"#),
        (ends("streams: [a]\nname: [x]"), "name must be a name"),
        ("from: { a: {}, b: {} }".into(), "from: takes one connector"),
        ("to: []".into(), "to: takes one connector"),
        ("from: {}".into(), "from: takes one connector"),
        ("from: Postgres".into(), "from: is not a connector name"),
        ("from: ../evil".into(), "from: is not a connector name"),
        ("from: { x: 5 }".into(), "settings of x must be `name: value`"),
        (s("[a: { from: 5 }]"), "from: of a stream takes settings of the connector"),
        (s("[a]\nsettings: { to: { x: 1 } }"), "belong to the connector under `to` at the top"),
        (s("[]"), "streams is empty"),
        (s("public.orders"), "streams must be a list"),
        (s("{ a: 1 }"), "streams must be a list"),
        (s("[[a]]"), "a stream is a name, or"),
        (s("[~]"), "a stream is a name, or"),
        (s("\n  - a:\n    write: merge"), "indent the settings further"),
        (s("[{ a: {}, b: {} }]"), "each stream needs its own `-`"),
        (s("[a: merge]"), "stream settings must be `name: value`"),
        (s("[a: { wrte: merge }]"), r#"unknown stream setting "wrte", did you mean "write"?"#),
        (s("[a: { mode: merge }]"), r#"did you mean "write"?"#),
        (
            s("[a: { write: apend }]"),
            r#"write must be one of: append, replace, merge; did you mean "append"?"#,
        ),
        (s("[a: { write: [x] }]"), "write must be one of: append, replace, merge"),
        (
            s("[a: { read: ful }]"),
            r#"read must be full, resume or { cursor: column }; did you mean "full"?"#,
        ),
        (s("[a: { read: cursor }]"), "read must be full, resume or { cursor: column }"),
        (s("[a: { read: { curser: x } }]"), "read must be full, resume or"),
        (s("[a: { read: { cursor: } }]"), "cursor must be a name"),
        (s("[a: { key: [] }]"), "key is empty"),
        (s("[a: { columns: [] }]"), "columns is empty"),
        (s("[a: { key: [x, x] }]"), "a column is listed twice in key"),
        (s("[a: { columns: [{}] }]"), "each column in columns must be a name"),
        (
            s("[a: { max_rejected: -1 }]"),
            "max_rejected must be a number of rows, a percentage or all",
        ),
        (s("[a: { as: '*' }]"), "as: must be one name, not a pattern"),
        (s("[public.*: { as: x }]"), "cannot rename many streams to one name"),
        (s("[a.]"), "this stream name cannot be read"),
        (s("[.a]"), "this stream name cannot be read"),
        (s(r#"['"a']"#), "this stream name cannot be read"),
        (s(r#"['"a"b']"#), "this stream name cannot be read"),
        (s(r#"['a"b']"#), "this stream name cannot be read"),
        (s("[public.ord*]"), r#"the only patterns are all, "*" and schema.*"#),
        (s("['*.a']"), "the only patterns are"),
        (s(r#"['public."*"']"#), "the only patterns are"),
        (s("[*]"), r#"To mean every stream, write "*" in quotes"#),
        (s("*"), r#"write "*" in quotes"#),
        (s("[a, a]"), "two streams load into the same target (the other is on line 3)"),
        (s("[x.a, { x.b: { as: x.a } }]"), "two streams load into the same target"),
        (
            ends("settings: { as: x }"),
            "`as` gives one stream another name, so it belongs to a stream",
        ),
        (ends("settings: [x]"), "settings must be `name: value`"),
        (
            s("[a: { together: true }]"),
            "`together` applies to the whole load, so it belongs under `settings`",
        ),
        (ends("settings: { wirte: merge }"), r#"unknown setting "wirte", did you mean "write"?"#),
        (ends("settings: { profil: small }"), r#"did you mean "profile"?"#),
        (ends("settings: { profile: big }"), "profile must be one of: auto, small, large"),
        (ends("settings: { parallelism: 0 }"), "parallelism must be a whole number, 1 or more"),
        (ends("settings: { parallelism: 4294967296 }"), "parallelism is too large"),
        (ends("settings: { together: yes }"), "together must be true or false"),
        (ends("settings: small"), "settings must be `name: value`"),
        (ends("streams: [a]\nstreams: [b]"), r#"key "streams" is written twice"#),
        ("from: { x: { p: 1, p: 2 } }".into(), r#"key "p" is written twice"#),
        ("from: { x: { [a]: 1 } }".into(), "a key must be a name"),
        (ends("x: &a 1"), "anchors (&name) are not supported"),
        ("a: &a 1\nb: *a".into(), "aliases (*name) are not supported"),
        (ends("name: !!str 1"), "tags (!name) are not supported"),
        (ends("---\nfrom: x"), "only one document is allowed"),
        ("from: {".into(), "this is not valid YAML"),
        (format!("a: {}{}", "[".repeat(40), "]".repeat(40)), "nested too deeply"),
        ("a: \u{e000}".into(), "private-use characters"),
        (ends("streams: [${NOPE}]"), "environment variable NOPE is not set"),
        (ends("streams:\n  - ${NOPE}: {}"), "environment variable NOPE is not set"),
        ("from: { x: { a: '${NOPE' } }".into(), "`${` has no closing `}`"),
        ("from: { x: { a: '${1A}' } }".into(), "expected ${NAME} or ${NAME:-default}"),
        ("from: { x: { a: '${A-b}' } }".into(), "expected ${NAME}"),
        ("from: { x: { a: '${A:-${B}' } }".into(), "a default cannot contain another variable"),
        ("from: { x: { a: $PG_URL } }".into(), "written ${NAME}, with braces"),
    ] {
        let message = err(&text).to_string();
        assert!(message.contains(want), "{text:?}\nwanted {want:?}\ngot {message}");
    }
}

#[test]
fn all_problems_at_once_with_their_positions() {
    let e = err("from: { postgres: { url: ${NOPE}, port: ${ALSO} } }
to: duckdb
streams:
  - public.orders:
      write: upsert
      colums: [a]
  - public.orders
setings: {}
");
    let got: Vec<_> = e.problems.iter().map(|p| (p.line, p.column)).collect();
    let at = |l, c| (Some(l), Some(c));
    assert_eq!(got, [at(1, 26), at(1, 41), at(5, 14), at(6, 7), at(7, 5), at(8, 1)], "{e}");
    assert!(e.to_string().starts_with("line 1, column 26: environment variable NOPE"), "{e}");
}

#[test]
fn an_unset_variable_is_reported_once() {
    let e = err("from: ${NOPE}\nto: duckdb\nstreams: ${NOPE}\nname: ${NOPE}");
    assert_eq!(e.problems.len(), 3, "{e}");
}

#[test]
fn no_value_appears_in_an_error_or_debug_output() {
    let url = env("PG_URL").unwrap();
    for text in [
        "from: ${PG_URL}".to_string(),
        format!("from: {url}"),
        format!("from: {{ '{url}': {{}} }}"),
        format!("from: {{ x: {SECRET} }}"),
        format!("from: {{ x: {{ p: {SECRET}, p: {SECRET} }} }}"),
        format!("from: {{ x: {{ '{url}': 1, '{url}': 2 }} }}"),
        format!("'{url}': 1"),
        format!("streams: [a: {{ '{url}': 1 }}]"),
        format!("streams: [a: {{ write: {SECRET}, read: ${{SECRET}}, key: {{ {SECRET}: 1 }} }}]"),
        format!("settings: {{ profile: ${{SECRET}}, parallelism: {SECRET}, together: {SECRET} }}"),
        format!("streams: {SECRET}"),
        format!("from: {{ x: {{ p: ${{A:-{SECRET}${{B}} }} }} }}"),
        format!("from: {{ x: {{ p: \"{SECRET}\\q\" }} }}"),
        format!("from: {{ x: {{ p: @{SECRET} }} }}"),
        format!("from: {{ x: {{ p: *{SECRET} }} }}"),
        format!("p: |{SECRET}"),
        format!("%{SECRET}"),
    ] {
        let e = err(&text);
        let out = format!("{e} {e:?}");
        assert!(!out.contains("hunter"), "{text}\n{out}");
    }
    let p = ok(&format!("{ENDS}streams: [a: {{ from: {{ p: {SECRET} }} }}]"));
    assert!(!format!("{p:?}").contains("hunter"));
    let p = ok("from: { x: { p: ${SECRET} } }\nto: { y: { p: s3cr3t-hunter2 } }\nstreams: [a]");
    assert!(!format!("{p:?} {p:#?}").contains("hunter"));
}

#[test]
fn load_names_the_pipeline_after_the_file() {
    let dir = std::env::temp_dir().join(format!("elver-config-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("sales.daily.yaml");
    std::fs::write(&path, format!("{ENDS}streams: [a]")).unwrap();
    assert_eq!(Pipeline::load(&path).unwrap().name, "sales.daily");

    std::fs::write(&path, "from: x\n").unwrap();
    let message = Pipeline::load(&path).unwrap_err().to_string();
    assert!(message.contains("sales.daily.yaml: missing to:"), "{message}");
    std::fs::write(&path, "from: [x]\n").unwrap();
    let message = Pipeline::load(&path).unwrap_err().to_string();
    assert!(message.contains("sales.daily.yaml:1:7: from: takes"), "{message}");

    std::fs::remove_dir_all(&dir).unwrap();
    let message = Pipeline::load(&path).unwrap_err().to_string();
    assert!(message.contains("sales.daily.yaml: cannot read the file"), "{message}");
}

#[test]
fn bad_rows_have_a_limit_and_a_place() {
    let of = |settings: &str, stream: &str| {
        let p = ok(&format!("{ENDS}streams: [sales.a: {stream}]\nsettings: {settings}"));
        (p.streams[0].max_rejected, p.streams[0].errors_target())
    };
    let usual = Some(id("sales.a_errors"));
    for (settings, stream, limit, place) in [
        ("{}", "{ max_rejected: 7 }", Limit::Rows(7), None),
        ("{}", "{ max_rejected: 2.5% }", Limit::Percent(2.5), None),
        ("{ max_rejected: all }", "{}", Limit::All, None),
        ("{ errors: true }", "{}", Limit::SAVED, usual.clone()),
        ("{ errors: true, max_rejected: 10% }", "{}", Limit::Percent(10.0), usual.clone()),
        ("{ errors: true }", "{ errors: false }", Limit::NONE, None),
        ("{}", "{ errors: \"bad_{stream}\" }", Limit::SAVED, Some(id("sales.bad_a"))),
        ("{ errors: \"bad.{stream}\" }", "{}", Limit::SAVED, Some(id("bad.a"))),
        ("{}", "{ errors: true, as: x }", Limit::SAVED, Some(id("x_errors"))),
    ] {
        assert_eq!(of(settings, stream), (limit, place), "{settings} {stream}");
    }
    for (stream, why) in [
        ("{ errors: true, max_rejected: 0 }", "could never save"),
        ("{ errors: [x] }", "errors must be"),
        ("{ max_rejected: 101% }", "max_rejected must be"),
        ("{ max_rejected: some }", "max_rejected must be"),
    ] {
        let e = err(&format!("{ENDS}streams: [a: {stream}]")).to_string();
        assert!(e.contains(why), "{stream}: {e}");
    }
    assert!(Limit::Percent(2.0).exceeded(3, 100) && !Limit::Percent(2.0).exceeded(2, 100));
    assert!(!Limit::Percent(2.0).exceeded(0, 0) && !Limit::All.exceeded(9, 9));
}

#[test]
fn a_stream_has_settings_of_its_own_for_both_connectors() {
    let all = streams("[a: { from: { path: ${PG_URL}, n: 1 }, to: { by: [x, y], z: null } }, b]");
    assert_eq!(all[0].own.from, json!({"path": env("PG_URL").unwrap(), "n": 1}));
    assert_eq!(all[0].own.to, json!({"by": ["x", "y"], "z": null}));
    assert_eq!(all[1].own, Own::default());
}
