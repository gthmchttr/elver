//! One connection to a server, and what its errors mean. Only this file and `wire.rs` know that
//! tiberius is asynchronous.

use crate::decode::utf16;
use crate::encode::Rows;
use crate::settings::{Settings, SQL_SERVER};
use crate::wire::{wait, Shared};
use elver_sdk::cancel::HookGuard;
use elver_sdk::protocol::{Error, ErrorClass, Result};
use elver_sdk::Cancel;
use futures_util::TryStreamExt;
use std::net::UdpSocket;
use std::path::Path;
use std::time::Duration;
use tiberius::error::Error as Tds;
use tiberius::numeric::Numeric;
use tiberius::{AuthMethod, Client, ColumnData, Config, Query, QueryItem, SqlBulkCopyOption};

/// The most that a packet can hold. The server may choose less.
const PACKET: u32 = 32_767;
/// The most bytes of a value that the library's bulk load takes.
const LONGEST_IN_BULK: usize = 65_535;
/// Where the SQL Server Browser listens.
const BROWSER: u16 = 1434;
/// The number of the error for a database that cannot be used.
const CANNOT_OPEN: u32 = 4060;
/// SQL Server 2017.
const OLDEST: u32 = 14;

/// What every connection starts with, whatever the server and the user have as defaults. Text is
/// quoted as the standard says, a failed statement ends its transaction, nothing is cut, and
/// messages are in English, so that values can be taken out of them.
const SESSION: &str = "SET LANGUAGE us_english; SET DATEFORMAT ymd; \
     SET ANSI_NULLS, ANSI_PADDING, ANSI_WARNINGS, ARITHABORT, CONCAT_NULL_YIELDS_NULL, \
     QUOTED_IDENTIFIER, XACT_ABORT ON; \
     SET NUMERIC_ROUNDABORT, IMPLICIT_TRANSACTIONS, NOCOUNT OFF; \
     SET ROWCOUNT 0; SET TEXTSIZE -1";

pub struct Connection {
    client: Client<Shared>,
    wire: Shared,
    /// The first part of the server's version, such as 16.
    pub version: u32,
    /// Of Microsoft's cloud, whose version says little.
    pub is_azure: bool,
    pub database: String,
    /// Nothing more can be said over this connection.
    lost: bool,
}

/// For answers that this connector did not ask for.
pub fn garbled() -> Error {
    Error::fatal("the server did not answer as expected")
}

impl Connection {
    pub fn open(settings: &Settings, cancel: &Cancel) -> Result<Self> {
        settings.server.first(cancel, |host| {
            let mut host = host.clone();
            if let Some(instance) = &settings.instance {
                let limit = settings.server.connect_timeout;
                host.1 = port_of(instance, (&host.0, BROWSER), limit).map_err(|e| {
                    let why = format!("cannot ask {} for its instance {instance}: {e}", host.0);
                    Error::new(ErrorClass::Transient, why)
                })?;
            }
            let db = Self::login(settings, host.clone(), cancel, 0);
            let mut db = match db {
                Err(e) if code(&e) == CANNOT_OPEN => {
                    if Self::is_starting(settings, host.clone(), cancel) {
                        let why =
                            "the server has just started and does not have the database ready yet";
                        return Err(Error::new(ErrorClass::Transient, why));
                    }
                    // It may have become ready just now.
                    Self::login(settings, host, cancel, 0)?
                }
                db => db?,
            };
            db.start()?;
            Ok(db)
        })
    }

    /// The server gives the same answer for a database that is not there and for one that it still
    /// repairs after a crash.
    fn is_starting(settings: &Settings, host: (String, u16), cancel: &Cancel) -> bool {
        let mut elsewhere = settings.clone();
        elsewhere.server.database = "master".into();
        let state = Self::login(&elsewhere, host, cancel, 0).and_then(|mut db| {
            // One that is being restored or repaired, and one that was not looked at yet.
            let sql = "SELECT 1 FROM sys.databases \
                       WHERE name = @P1 AND (state IN (1, 2, 3) OR collation_name IS NULL)";
            db.value(sql, &[&settings.server.database])
        });
        match state {
            Ok(found) => found.is_some(),
            Err(e) => e.class == ErrorClass::Transient,
        }
    }

    /// Servers in the cloud may send us to another one.
    fn login(
        settings: &Settings,
        host: (String, u16),
        cancel: &Cancel,
        moved: u32,
    ) -> Result<Self> {
        let server = &settings.server;
        let stream = server.connect(&host, Path::new(""))?;
        let guard = stream.cut_on(cancel).map_err(|e| server.unreachable(&host, e))?;
        let wire = Shared::new(stream, server, &host);
        let mut config = Config::new();
        config.host(&host.0);
        config.port(host.1);
        if !server.database.is_empty() {
            config.database(&server.database);
        }
        config.authentication(match &settings.token {
            Some(token) => AuthMethod::aad_token(token),
            None => {
                AuthMethod::sql_server(&server.user, server.password.as_deref().unwrap_or_default())
            }
        });
        config.application_name("elver");
        config.packet_size(PACKET);
        config.readonly(settings.read_only);
        // The socket has a limit of its own, and later a statement may take as long as it needs.
        config.handshake_timeout(None);
        config.command_timeout(None);
        let client = match wait(Client::connect(config, wire.clone())) {
            Ok(client) => client,
            Err(Tds::Routing { host, port }) if moved < 3 => {
                drop(guard);
                return Self::login(settings, (host, port), cancel, moved + 1);
            }
            Err(e) => {
                let problem = wire.lock()?.take_problem();
                return Err(problem.unwrap_or_else(|| match e {
                    Tds::Io { kind, .. } => server.unreachable(&host, kind.into()),
                    e => read_error(&e),
                }));
            }
        };
        let unlimited = wire.lock()?.stream().and_then(|s| s.set_read_timeout(None));
        unlimited.map_err(|e| server.unreachable(&host, e))?;
        let database = String::new();
        Ok(Self { client, wire, version: 0, is_azure: false, database, lost: false })
    }

    fn start(&mut self) -> Result<()> {
        self.batch(SESSION)?;
        let sql = "SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)), \
                   CAST(SERVERPROPERTY('EngineEdition') AS int), DB_NAME()";
        let row = self.query(sql, &[])?.into_iter().next().unwrap_or_default();
        let [Some(version), Some(edition), Some(database)] = &row[..] else {
            return Err(garbled());
        };
        self.version = version.split('.').next().and_then(|v| v.parse().ok()).unwrap_or(0);
        self.is_azure = ["5", "8", "9", "11", "12"].contains(&&**edition);
        self.database = database.clone();
        if self.version < OLDEST && !self.is_azure {
            return Err(Error::config(format!(
                "this server is SQL Server {version}; SQL Server 2017 ({OLDEST}.0) or newer is \
                 needed"
            )));
        }
        Ok(())
    }

    fn failed(&mut self, e: Tds) -> Error {
        // After these the server closes the connection.
        self.lost |= !matches!(&e, Tds::Server(e) if e.class() < 20);
        read_error(&e)
    }

    fn usable(&self) -> Result<()> {
        match self.lost {
            false => Ok(()),
            true => Err(SQL_SERVER.lost(std::io::ErrorKind::UnexpectedEof.into())),
        }
    }

    pub fn is_lost(&self) -> bool {
        self.lost
    }

    /// Runs statements as they are, also those that begin and end transactions.
    pub fn batch(&mut self, sql: &str) -> Result<()> {
        self.usable()?;
        let done = wait(async { self.client.simple_query(sql).await?.into_results().await });
        done.map(drop).map_err(|e| self.failed(e))
    }

    /// Runs one statement, with parameters `@P1`, `@P2`. Returns how many rows it changed.
    pub fn execute(&mut self, sql: &str, params: &[&str]) -> Result<u64> {
        self.usable()?;
        let params: Vec<_> = params.iter().map(|p| p as &dyn tiberius::ToSql).collect();
        let done = wait(self.client.execute(sql, &params));
        done.map(|done| done.total()).map_err(|e| self.failed(e))
    }

    /// Hands over each row that one statement selects.
    pub fn rows(
        &mut self,
        sql: &str,
        params: &[&str],
        mut take: impl FnMut(&mut dyn Iterator<Item = ColumnData<'static>>) -> Result<()>,
    ) -> Result<()> {
        self.usable()?;
        let params: Vec<_> = params.iter().map(|p| p as &dyn tiberius::ToSql).collect();
        let mut problem = None;
        let done = wait(async {
            let mut sent = match params.is_empty() {
                true => self.client.simple_query(sql).await?,
                false => self.client.query(sql, &params).await?,
            };
            while let Some(item) = sent.try_next().await? {
                let QueryItem::Row(row) = item else { continue };
                if let Err(e) = take(&mut row.into_iter()) {
                    problem = Some(e);
                    break;
                }
            }
            Ok(())
        });
        if let Some(e) = problem {
            // The rest is still on its way.
            self.lost = true;
            return Err(e);
        }
        done.map_err(|e| self.failed(e))
    }

    /// Everything that one statement selects, as text. Only for whole numbers, truth values and
    /// Unicode text, also as its bytes.
    pub fn query(&mut self, sql: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
        let mut all = vec![];
        self.rows(sql, params, |row| {
            all.push(row.map(text).collect::<Result<_>>()?);
            Ok(())
        })?;
        Ok(all)
    }

    /// The first value of the first row.
    pub fn value(&mut self, sql: &str, params: &[&str]) -> Result<Option<String>> {
        Ok(self.query(sql, params)?.into_iter().flatten().next().flatten())
    }

    /// Adds some of the rows to a table whose columns are in the same order, and have the types that
    /// new columns get. `table` is as in [`bracketed`](crate::catalog::bracketed). After a failure
    /// some may be there, and the connection is lost.
    pub fn load(&mut self, table: &str, rows: &Rows, which: Vec<usize>) -> Result<()> {
        self.usable()?;
        let (short, long) = rows.split(which, LONGEST_IN_BULK);
        let done = self.bulk(table, rows, &short).and_then(|()| self.insert(table, rows, &long));
        // The server may still wait for more.
        self.lost |= done.is_err();
        done
    }

    fn bulk(&mut self, table: &str, rows: &Rows, which: &[usize]) -> Result<()> {
        let expected = which.len() as u64;
        if expected == 0 {
            return Ok(());
        }
        let options = SqlBulkCopyOption::TableLock | SqlBulkCopyOption::KeepNulls;
        let mut problem = None;
        let done = wait(async {
            let mut load =
                self.client.bulk_insert_with_options(table, &["*"], options, &[]).await?;
            for i in which {
                match rows.row(*i) {
                    Ok(row) => load.send(row).await?,
                    Err(e) => {
                        problem = Some(e);
                        return Ok(expected);
                    }
                }
            }
            load.finalize().await.map(|done| done.total())
        });
        match (problem, done) {
            (Some(e), _) => Err(e),
            (_, Ok(loaded)) if loaded == expected => Ok(()),
            (_, Ok(loaded)) => {
                let why = format!("{expected} rows were sent, but the server has {loaded}");
                Err(Error::fatal(why))
            }
            (_, Err(e)) => Err(self.failed(e)),
        }
    }

    /// One by one, in one transaction.
    fn insert(&mut self, table: &str, rows: &Rows, which: &[usize]) -> Result<()> {
        if which.is_empty() {
            return Ok(());
        }
        self.batch("BEGIN TRANSACTION")?;
        for i in which {
            let mut params = vec![];
            let values = rows.row(*i)?.into_iter().enumerate().map(|(column, value)| {
                if rows.is_null(column, *i) {
                    return "NULL".into();
                }
                params.push(match value {
                    ColumnData::Numeric(Some(n)) => ColumnData::String(Some(digits(n).into())),
                    value => value,
                });
                format!("@P{}", params.len())
            });
            let values = values.collect::<Vec<String>>().join(", ");
            let mut insert = Query::new(format!("INSERT INTO {table} VALUES ({values})"));
            insert.bind_iter(params);
            let done = wait(insert.execute(&mut self.client)).map_err(|e| self.failed(e))?;
            if done.total() != 1 {
                return Err(garbled());
            }
        }
        self.batch("COMMIT")
    }

    /// Cuts the connection when cancelled. The server then gives up what it is doing, and rolls it
    /// back.
    pub fn cut_on(&self, cancel: &Cancel) -> Result<HookGuard> {
        let mut wire = self.wire.lock()?;
        wire.stream().and_then(|s| s.cut_on(cancel)).map_err(|e| SQL_SERVER.lost(e))
    }
}

fn text(value: ColumnData) -> Result<Option<String>> {
    Ok(match value {
        ColumnData::String(v) => v.map(|v| v.into_owned()),
        ColumnData::U8(v) => v.map(|v| v.to_string()),
        ColumnData::I16(v) => v.map(|v| v.to_string()),
        ColumnData::I32(v) => v.map(|v| v.to_string()),
        ColumnData::I64(v) => v.map(|v| v.to_string()),
        ColumnData::Bit(v) => v.map(|v| u8::from(v).to_string()),
        ColumnData::Binary(Some(v)) => Some(utf16(&v)?),
        ColumnData::Binary(None) => None,
        _ => return Err(garbled()),
    })
}

/// The library gives a number that is below one, and has 38 digits, one digit too many.
fn digits(n: Numeric) -> String {
    let scale = usize::from(n.scale());
    let digits = format!("{:0>1$}", n.value().unsigned_abs(), scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    format!("{}{whole}.{fraction}", if n.value() < 0 { "-" } else { "" })
}

/// Asks the machine which port its instance of this name has.
fn port_of(instance: &str, browser: (&str, u16), limit: Duration) -> std::io::Result<u16> {
    use std::io::{Error, ErrorKind};
    let socket = UdpSocket::bind("0.0.0.0:0").or_else(|_| UdpSocket::bind("[::]:0"))?;
    socket.set_read_timeout(Some(limit))?;
    socket.connect(browser)?;
    socket.send(&[&[4], instance.as_bytes(), &[0]].concat())?;
    let mut answer = [0; 4096];
    let length = socket.recv(&mut answer)?;
    // A few bytes, and then names and values: `...;tcp;1433;...`
    let answer = String::from_utf8_lossy(&answer[..length]).into_owned();
    let mut parts = answer.split(';').skip_while(|p| !p.eq_ignore_ascii_case("tcp"));
    let port = parts.nth(1).and_then(|p| p.parse().ok());
    port.ok_or_else(|| Error::new(ErrorKind::NotFound, "it has none that listens for TCP"))
}

// Errors.

fn read_error(e: &Tds) -> Error {
    match e {
        Tds::Server(e) => {
            let why = without_values(e.code(), e.message());
            let why = format!("SQL Server says: {why} [{}]", e.code());
            Error::new(classify(e.code(), e.class()), why)
        }
        Tds::Io { kind, .. } => SQL_SERVER.lost((*kind).into()),
        // Its text may have the value.
        Tds::BulkInput(_) => {
            Error::new(ErrorClass::BadData, "a value is too long for the key column of the target")
        }
        Tds::Routing { .. } => Error::config("the server sends us from one address to the next"),
        e => Error::fatal(format!("cannot talk to SQL Server: {e}")),
    }
}

/// The number of an error of the server, or 0.
pub fn code(e: &Error) -> u32 {
    let code = e.message.rsplit_once('[').and_then(|(_, code)| code.strip_suffix(']'));
    code.and_then(|code| code.parse().ok()).unwrap_or(0)
}

/// Errors end up in logs, where the user's data has no place. The session has the server speak
/// English, so its texts are known.
fn without_values(code: u32, message: &str) -> String {
    let (start, end) = match code {
        // The duplicate key value is (1, x).
        1505 | 2601 | 2627 => ("key value is (", ")"),
        // Conversion failed when converting the nvarchar value 'x' to data type int.
        244 | 245 | 248 | 8114 => (" value '", "' "),
        // SqlHierarchyId.Parse failed because the input string 'x' is not ...
        6522 => ("input string '", "' "),
        // Truncated value: 'x'.
        2628 => ("value: '", "'"),
        // An error that a trigger or procedure made up may say anything, as a constraint's name may.
        _ => return message.into(),
    };
    let Some(from) = message.find(start).map(|i| i + start.len()) else { return message.into() };
    let to = message.rfind(end).filter(|to| *to >= from).unwrap_or(message.len());
    format!("{}...{}", &message[..from], &message[to..])
}

fn classify(code: u32, severity: u8) -> ErrorClass {
    use ErrorClass::*;
    match code {
        // Waiting, or doing the same again, may help: locks, deadlocks, rows or tables that changed
        // since the snapshot, a server that starts, stops, upgrades itself, moves or is busy.
        601
        | 617
        | 921
        | 922
        | 923
        | 927
        | 942
        | 952
        | 976
        | 978
        | 983
        | 1204
        | 1205
        | 1222
        | 3906
        | 3941
        | 3948
        | 3957..=3961
        | 3966
        | 4221
        | 6001..=6006
        | 8645
        | 8651
        | 9001
        | 10_928
        | 10_929
        | 17_142
        | 17_187..=17_198
        | 18_401
        | 18_451
        | 18_461
        | 35_279
        | 40_143
        | 40_197
        | 40_501
        | 40_540
        | 40_613
        | 41_301..=41_325
        | 49_918..=49_920 => Transient,

        // Logins, permissions, and databases that are not there or cannot be used this way.
        229 | 230 | 262 | 297 | 300 | 911 | 916 | 1088 | 3952 | 4060 | 4064 | 18_450..=18_488 => {
            Config
        }
        // Values that do not fit, and constraints.
        220
        | 232
        | 235
        | 241..=248
        | 511
        | 515
        | 517
        | 547
        | 550
        | 1505
        | 2601
        | 2627
        | 2628
        | 4815
        | 4819
        | 4863
        | 6522
        | 7339
        | 8114
        | 8115
        | 8134
        | 8152
        | 8169
        | 9400..=9500
        | 13_608
        | 13_609
        | 13_614
        | 42_203..=42_209 => BadData,
        // Raised by triggers and procedures.
        50_000.. => BadData,
        // Columns or tables that are missing, there twice, too many, or that others depend on.
        207 | 208 | 1702 | 1919 | 1946 | 2705 | 3725..=3728 | 4902 | 4922 | 4924 | 5074 => Schema,
        // A variable that nobody declared can only be from `where`.
        137 => Config,
        // The server numbers the rows itself.
        8102 => Config,
        _ => match severity {
            14 => Config,
            // Out of memory or disk, and worse.
            17.. => Transient,
            _ => Fatal,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_do_not_show_values() {
        let shown = |code, text| without_values(code, text);
        let text = "Violation of PRIMARY KEY constraint 'pk'. Cannot insert duplicate key in \
                    object 'dbo.t'. The duplicate key value is (1, a)b).";
        assert!(shown(2627, text).ends_with("key value is (...)."), "{}", shown(2627, text));
        let text = "Conversion failed when converting the nvarchar value 'it's' to data type int.";
        let expected =
            "Conversion failed when converting the nvarchar value '...' to data type int.";
        assert_eq!(shown(245, text), expected);
        let text = "String or binary data would be truncated in table 't', column 'c'. Truncated \
                    value: 'secret'.";
        assert!(shown(2628, text).ends_with("Truncated value: '...'."));
        assert_eq!(shown(245, "in other words"), "in other words");
        assert_eq!(shown(208, "Invalid object name 'x'."), "Invalid object name 'x'.");
    }

    #[test]
    fn codes_are_found_again() {
        assert_eq!(code(&Error::fatal("SQL Server says: no [3961]")), 3961);
        assert_eq!(code(&Error::fatal("no code")), 0);
        assert_eq!(classify(1205, 13), ErrorClass::Transient);
        assert_eq!(classify(9002, 17), ErrorClass::Transient);
        assert_eq!(classify(18_456, 14), ErrorClass::Config);
        assert_eq!(classify(102, 15), ErrorClass::Fatal);
        assert_eq!(classify(50_001, 16), ErrorClass::BadData);
    }

    #[test]
    fn the_browser_knows_the_port() {
        let browser = UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = browser.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let mut asked = vec![];
            for answer in ["ServerName;A;InstanceName;X;tcp;1455;;", "ServerName;A;np;pipe;;"] {
                let mut buf = [0; 64];
                let (length, from) = browser.recv_from(&mut buf).unwrap();
                asked.push(buf[..length].to_vec());
                let answer = [&[5, answer.len() as u8, 0], answer.as_bytes()].concat();
                browser.send_to(&answer, from).unwrap();
            }
            asked
        });
        let ask = || port_of("X", ("127.0.0.1", port), Duration::from_secs(5));
        assert_eq!(ask().unwrap(), 1455);
        assert!(ask().unwrap_err().to_string().contains("none that listens"));
        assert_eq!(server.join().unwrap(), [b"\x04X\0", b"\x04X\0"]);
    }
}
