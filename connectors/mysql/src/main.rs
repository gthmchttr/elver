mod login;
mod settings;
mod wire;
fn main() {
    let cfg = serde_json::json!({"url": std::env::args().nth(1).unwrap()});
    let s = settings::Settings::new(&cfg).unwrap();
    match wire::Connection::open(&s, &Default::default()) {
        Ok(mut c) => {
            let v = c.version;
            println!("{v:?} {:?}", c.query("SHOW STATUS LIKE 'Ssl_cipher'", &[]));
            c.start("SELECT 1, 'x', NULL, 2.5").unwrap();
            while let Some(r) = c.next().unwrap() {
                println!("{r:?}")
            }
        }
        Err(e) => println!("ERR {e:?}"),
    }
}
