//! A web server for tests, and one that stands between us and a store and breaks connections.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    /// With what follows `?`.
    pub target: String,
    /// Names in small letters.
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl Request {
    pub fn header(&self, name: &str) -> &str {
        self.headers.get(name).map_or("", String::as_str)
    }

    fn read(from: &mut impl BufRead) -> Option<Self> {
        let mut line = String::new();
        from.read_line(&mut line).ok().filter(|n| *n > 0)?;
        let mut words = line.split_whitespace();
        let (method, target) = (words.next()?.to_owned(), words.next()?.to_owned());
        let (headers, body) = message(from, false)?;
        Some(Self { method, target, headers, body })
    }
}

type Headers = BTreeMap<String, String>;

/// Headers and body of a request or an answer.
fn message(from: &mut impl BufRead, to_the_end: bool) -> Option<(Headers, Vec<u8>)> {
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        from.read_line(&mut line).ok().filter(|n| *n > 0)?;
        let Some((name, value)) = line.trim_end().split_once(':') else { break };
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let mut body = vec![];
    if headers.get("transfer-encoding").is_some_and(|e| e.contains("chunked")) {
        loop {
            let mut line = String::new();
            from.read_line(&mut line).ok()?;
            let size = usize::from_str_radix(line.trim().split(';').next()?, 16).ok()?;
            let mut chunk = vec![0; size + 2];
            from.read_exact(&mut chunk).ok()?;
            if size == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..size]);
        }
        headers.remove("transfer-encoding");
    } else if let Some(size) = headers.get("content-length") {
        body.resize(size.parse().ok()?, 0);
        from.read_exact(&mut body).ok()?;
    } else if to_the_end {
        from.read_to_end(&mut body).ok()?;
    }
    Some((headers, body))
}

#[derive(Debug, Clone, Default)]
pub struct Reply {
    /// 0 closes the connection without an answer.
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// Says that this many bytes more will come, and closes the connection.
    pub missing: usize,
    /// Does not say how long the body is.
    pub silent: bool,
}

impl Reply {
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self { status, body: body.into(), ..Self::default() }
    }

    pub fn with(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    fn write(&self, to: &mut impl Write, head: bool) -> std::io::Result<()> {
        if self.status == 0 {
            return Ok(());
        }
        let mut text = format!("HTTP/1.1 {} Answer\r\nconnection: close\r\n", self.status);
        for (name, value) in &self.headers {
            text += &format!("{name}: {value}\r\n");
        }
        let sized = self.headers.iter().any(|(n, _)| n == "content-length");
        if !sized && !self.silent && ![204, 304].contains(&self.status) {
            text += &format!("content-length: {}\r\n", self.body.len() + self.missing);
        }
        to.write_all(format!("{text}\r\n").as_bytes())?;
        if !head {
            to.write_all(&self.body)?;
        }
        to.flush()
    }
}

/// Answers until the test program ends. Returns the address, like `http://127.0.0.1:1234`.
pub fn serve(answer: impl Fn(Request) -> Reply + Send + Sync + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let answer = Arc::new(answer);
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let answer = answer.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                if let Some(request) = Request::read(&mut reader) {
                    let head = request.method == "HEAD";
                    let _ = answer(request).write(&mut (&stream), head);
                }
            });
        }
    });
    address
}

/// Sends a request on and returns the answer.
pub fn forward(host: &str, request: &Request) -> Option<Reply> {
    let mut stream = TcpStream::connect(host).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(60))).ok()?;
    let mut text = format!("{} {} HTTP/1.1\r\n", request.method, request.target);
    for (name, value) in &request.headers {
        if !["connection", "content-length", "transfer-encoding", "expect"].contains(&&**name) {
            text += &format!("{name}: {value}\r\n");
        }
    }
    text += &format!("connection: close\r\ncontent-length: {}\r\n\r\n", request.body.len());
    stream.write_all(text.as_bytes()).ok()?;
    stream.write_all(&request.body).ok()?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let status: u16 = line.split_whitespace().nth(1)?.parse().ok()?;
    let head = request.method == "HEAD";
    let (headers, body) = if head || [204, 304].contains(&status) {
        let mut headers = BTreeMap::new();
        for line in reader.lines().map_while(Result::ok) {
            let Some((name, value)) = line.split_once(':') else { break };
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        (headers, vec![])
    } else {
        message(&mut reader, true)?
    };
    let keep = |(name, _): &(String, String)| {
        !["connection", "transfer-encoding", "keep-alive"].contains(&&**name)
            && (head || name != "content-length")
    };
    let headers = headers.into_iter().filter(keep).collect();
    Some(Reply { status, headers, body, ..Reply::default() })
}

/// What a [`proxy`] does with a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Way {
    Fine,
    /// The connection breaks before the store has it.
    CutBefore,
    /// It breaks when the store has done it.
    CutAfter,
    /// It breaks, and the store gets it some time later.
    Late,
    Busy,
    Slow,
}

/// Requests as they went to the store, in order.
pub type Log = Arc<Mutex<Vec<Request>>>;

pub fn proxy(to: &str, way: impl Fn(&Request) -> Way + Send + Sync + 'static) -> (String, Log) {
    let host = to.trim_start_matches("http://").split('/').next().unwrap().to_owned();
    let log = Log::default();
    let seen = log.clone();
    let address = serve(move |request| {
        let way = way(&request);
        if ![Way::CutBefore, Way::Busy].contains(&way) {
            let small = Some(request.body.clone()).filter(|b| b.len() < 10_000);
            let body = small.unwrap_or_default();
            seen.lock().unwrap().push(Request { body, ..request.clone() });
        }
        match way {
            Way::CutBefore => return Reply::default(),
            Way::Busy => return Reply::new(503, "<Error><Code>SlowDown</Code></Error>"),
            Way::Late => {
                let host = host.clone();
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(100));
                    forward(&host, &request)
                });
                return Reply::default();
            }
            Way::Slow => std::thread::sleep(Duration::from_millis(100)),
            Way::Fine | Way::CutAfter => {}
        }
        let reply = forward(&host, &request).unwrap_or_default();
        if way == Way::CutAfter {
            Reply::default()
        } else {
            reply
        }
    });
    (address, log)
}
