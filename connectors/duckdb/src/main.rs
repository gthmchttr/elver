fn main() {
    let db = duckdb::Connection::open_in_memory().unwrap();
    let q = "SELECT string_agg(extension_name || ':' || loaded, ' ') FROM duckdb_extensions() WHERE installed";
    println!("{}", db.query_row(q, [], |r| r.get::<_, String>(0)).unwrap());
    println!("{}", db.query_row("SELECT version()", [], |r| r.get::<_, String>(0)).unwrap());
}
