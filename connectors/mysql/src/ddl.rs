//! What statements in the binary log do to tables that are followed.
//!
//! The log has the rows that a transaction changed, but not what a change of a table made of its
//! rows. So a statement is only let through if it is known to leave them as they were, or to change
//! them in a way that everybody can repeat, such as a new column that is null.

use crate::binlog::Query;

#[derive(Debug, Clone, PartialEq)]
enum Token {
    /// Not in quotes, so it may be a keyword. In upper case, with the word as it was written.
    Word(String, String),
    /// A name in quotes. Whether `"` is one depends on settings, so both is possible.
    Quoted(String),
    Text,
    Sign(char),
}

impl Token {
    fn name(&self) -> Option<&str> {
        match self {
            Self::Word(_, name) | Self::Quoted(name) => Some(name),
            _ => None,
        }
    }

    fn is(&self, word: &str) -> bool {
        matches!(self, Self::Word(upper, _) if upper == word)
    }
}

const ANSI_QUOTES: u64 = 1 << 2;
const NO_BACKSLASH_ESCAPES: u64 = 1 << 20;
const STRICT: u64 = 1 << 21 | 1 << 22;

fn tokens(sql: &str, sql_mode: u64) -> Vec<Token> {
    let mut all = vec![];
    let mut rest = sql.char_indices().peekable();
    // Inside `/*! ... */`, which servers run although it looks like a comment.
    let mut in_comment = false;
    while let Some((at, c)) = rest.next() {
        let behind = &sql[at..];
        let mut skip = |bytes: usize| while rest.next_if(|(i, _)| *i < at + bytes).is_some() {};
        match c {
            '#' => skip(behind.find('\n').unwrap_or(behind.len())),
            '-' if behind.starts_with("--") && !behind[2..].starts_with(|c: char| c > ' ') => {
                skip(behind.find('\n').unwrap_or(behind.len()));
            }
            '/' if behind.starts_with("/*!") || behind.starts_with("/*M!") => {
                let start = behind.find('!').unwrap_or(0) + 1;
                let digits = behind[start..].bytes().take_while(u8::is_ascii_digit).count();
                skip(start + digits);
                in_comment = true;
            }
            '*' if in_comment && behind.starts_with("*/") => {
                skip(2);
                in_comment = false;
            }
            '/' if behind.starts_with("/*") => {
                skip(behind[2..].find("*/").map_or(behind.len(), |end| end + 4));
            }
            '`' | '"' | '\'' => {
                let is_name = c == '`' || (c == '"' && sql_mode & ANSI_QUOTES != 0);
                let escapes = !is_name && sql_mode & NO_BACKSLASH_ESCAPES == 0;
                let mut name = String::new();
                while let Some((_, next)) = rest.next() {
                    if next == '\\' && escapes {
                        rest.next();
                    } else if next != c || rest.next_if(|(_, n)| *n == c).is_some() {
                        name.push(next);
                    } else {
                        break;
                    }
                }
                all.push(if is_name { Token::Quoted(name) } else { Token::Text });
            }
            c if c.is_whitespace() => {}
            c if c.is_alphanumeric() || c == '_' || c == '$' || c == '@' || !c.is_ascii() => {
                let part = |c: char| c.is_alphanumeric() || "_$@".contains(c) || !c.is_ascii();
                let word = &behind[..behind.find(|c| !part(c)).unwrap_or(behind.len())];
                skip(word.len());
                all.push(Token::Word(word.to_ascii_uppercase(), word.to_string()));
            }
            c => all.push(Token::Sign(c)),
        }
    }
    all
}

/// Where a statement puts a column.
#[derive(Debug, Clone, PartialEq)]
pub enum Spot {
    First,
    After(String),
    /// Where it was, or behind all others if it is new.
    Same,
}

/// What a statement did to one column.
#[derive(Debug, Clone, PartialEq)]
pub enum Touch {
    Added(String, Spot),
    Dropped(String),
    /// It may have another type now.
    Changed(String, Spot),
    /// Only what it gets by default, or who sees it.
    Default(String),
    /// Every column with text may have another character set now.
    AllText,
}

impl Touch {
    /// Does the same to a list of names. `false` if it makes no difference, as if somebody adds a
    /// column with `IF NOT EXISTS` that is there already.
    pub fn repeat(&self, names: &mut Vec<String>) -> bool {
        let find = |names: &[String], name: &str| {
            names.iter().position(|n| n.to_lowercase() == name.to_lowercase())
        };
        let place = |names: &mut Vec<String>, name: String, spot: &Spot| {
            let at = match spot {
                Spot::First => Some(0),
                Spot::After(other) => find(names, other).map(|i| i + 1),
                Spot::Same => None,
            };
            names.insert(at.unwrap_or(names.len()), name);
        };
        match self {
            Self::Added(name, spot) => match find(names, name) {
                Some(_) => return false,
                None => place(names, name.clone(), spot),
            },
            Self::Dropped(name) => match find(names, name) {
                Some(i) => drop(names.remove(i)),
                None => return false,
            },
            Self::Changed(name, spot) => match find(names, name) {
                Some(_) if *spot == Spot::Same => {}
                Some(i) => {
                    let name = names.remove(i);
                    place(names, name, spot);
                }
                None => return false,
            },
            Self::AllText => {}
            Self::Default(_) => return false,
        }
        true
    }
}

/// What a statement did, as far as it matters.
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    /// Rows of this table changed without a trace, for this reason.
    Lost(usize, String),
    /// The columns of a table changed. `true` if the server refused values that do not fit.
    Altered(usize, Vec<Touch>, bool),
}

/// A statement that is part of a transaction rather than of the data.
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Begin,
    Commit,
    Rollback,
    Savepoint(String),
    RollbackTo(String),
    /// The first part of a transaction that ends in `XA PREPARE`.
    XaBegin,
    XaEnd,
    XaCommit(Vec<u8>),
    XaRollback(Vec<u8>),
    /// Anything else. `true` if rows follow it before the transaction ends.
    Statement(bool),
}

/// The parts of a transaction as every server writes them.
pub fn step(sql: &str) -> Step {
    let mut words = sql.split_ascii_whitespace();
    let mut word = || words.next().unwrap_or_default().to_ascii_uppercase();
    let (first, second) = (word(), word());
    let name = |after: &str| {
        let name = sql.trim_start().get(after.len()..).unwrap_or_default().trim();
        let inner = name.strip_prefix('`').and_then(|n| n.strip_suffix('`'));
        inner.map_or(name.to_string(), |n| n.replace("``", "`"))
    };
    match (&*first, &*second) {
        ("BEGIN", _) => Step::Begin,
        ("COMMIT", _) => Step::Commit,
        ("ROLLBACK", "TO") => {
            let rest = if word() == "SAVEPOINT" { "ROLLBACK TO SAVEPOINT" } else { "ROLLBACK TO" };
            Step::RollbackTo(name(rest))
        }
        ("ROLLBACK", _) => Step::Rollback,
        ("SAVEPOINT", _) => Step::Savepoint(name("SAVEPOINT")),
        ("XA", "START" | "BEGIN") => Step::XaBegin,
        ("XA", "END") => Step::XaEnd,
        ("XA", "COMMIT") => Step::XaCommit(xid(sql)),
        ("XA", "ROLLBACK") => Step::XaRollback(xid(sql)),
        // MySQL makes a table from a query in one transaction with its rows.
        _ => Step::Statement(sql.trim_end().ends_with("START TRANSACTION")),
    }
}

/// `X'6f6e65',X'74776f',7` in the form of [`xid_of`].
pub fn xid(sql: &str) -> Vec<u8> {
    let mut parts = sql.split('\'').skip(1).step_by(2).map(|digits| {
        let pairs = digits.as_bytes().chunks(2);
        let byte = |p: &[u8]| u8::from_str_radix(std::str::from_utf8(p).ok()?, 16).ok();
        pairs.filter_map(byte).collect::<Vec<u8>>()
    });
    let (global, branch) = (parts.next().unwrap_or_default(), parts.next().unwrap_or_default());
    let format = sql.rsplit(',').next().and_then(|f| f.trim().parse().ok()).unwrap_or(1);
    xid_of(format, &global, &branch)
}

/// The name of a prepared transaction, to compare it with others.
pub fn xid_of(format: u32, global: &[u8], branch: &[u8]) -> Vec<u8> {
    let mut all = format.to_le_bytes().to_vec();
    all.extend((global.len() as u32).to_le_bytes());
    all.extend(global);
    all.extend(branch);
    all
}

/// The tables that are followed, by database and name.
pub struct Followed {
    pub tables: Vec<(String, String)>,
    pub ignores_case: bool,
}

/// Reads a statement from its start.
struct Parser<'a> {
    tokens: &'a [Token],
    followed: &'a Followed,
    query: &'a Query<'a>,
}

/// A table that a statement names.
struct Named {
    database: String,
    name: String,
}

impl<'a> Parser<'a> {
    /// Skips the words if they come next, in this order.
    fn eat(&mut self, words: &str) -> bool {
        let mut rest = self.tokens;
        for word in words.split(' ') {
            match rest.split_first() {
                Some((token, after)) if token.is(word) => rest = after,
                _ => return false,
            }
        }
        self.tokens = rest;
        true
    }

    fn eat_one(&mut self, words: &[&str]) -> bool {
        words.iter().any(|w| self.eat(w))
    }

    fn sign(&mut self, sign: char) -> bool {
        let found = self.tokens.first() == Some(&Token::Sign(sign));
        if found {
            self.tokens = &self.tokens[1..];
        }
        found
    }

    fn name(&mut self) -> Option<&'a str> {
        let (first, rest) = self.tokens.split_first()?;
        self.tokens = rest;
        first.name()
    }

    /// Where a column goes, which is at the end of what is said about it.
    fn spot(&self) -> Spot {
        match self.tokens {
            [.., last] if last.is("FIRST") => Spot::First,
            [.., after, last] if after.is("AFTER") => {
                last.name().map_or(Spot::Same, |name| Spot::After(name.into()))
            }
            _ => Spot::Same,
        }
    }

    fn table(&mut self) -> Option<Named> {
        let first = self.name()?.to_string();
        Some(match self.sign('.') {
            true => Named { database: first, name: self.name()?.to_string() },
            false => Named { database: self.query.database.to_string(), name: first },
        })
    }

    fn tables(&mut self) -> Vec<Named> {
        let mut all = vec![];
        while let Some(table) = self.table() {
            all.push(table);
            if !self.sign(',') {
                break;
            }
        }
        all
    }

    fn same(&self, a: &str, b: &str) -> bool {
        // Written in letters that nobody can tell for sure.
        let unsure = self.query.foreign && !a.is_ascii() && !b.is_ascii();
        unsure
            || match self.followed.ignores_case {
                true => a.to_lowercase() == b.to_lowercase(),
                false => a == b,
            }
    }

    fn position(&self, named: &Named) -> Option<usize> {
        let is =
            |t: &(String, String)| self.same(&t.0, &named.database) && self.same(&t.1, &named.name);
        self.followed.tables.iter().position(is)
    }

    /// Those of the followed tables whose name comes up anywhere in what is left.
    fn mentioned(&self) -> Vec<usize> {
        let mentions = |t: &(String, String)| {
            self.tokens.iter().filter_map(Token::name).any(|name| self.same(&t.1, name))
        };
        (0..self.followed.tables.len()).filter(|i| mentions(&self.followed.tables[*i])).collect()
    }

    fn lost(&self, named: &[Named], why: &str) -> Vec<Effect> {
        let of = |t: &Named| Some(Effect::Lost(self.position(t)?, why.to_string()));
        named.iter().filter_map(of).collect()
    }
}

/// Statements about anything but the rows of tables.
const HARMLESS: [&str; 26] = [
    "ANALYZE",
    "OPTIMIZE",
    "REPAIR",
    "CHECK",
    "CHECKSUM",
    "GRANT",
    "REVOKE",
    "SET",
    "FLUSH",
    "INSTALL",
    "UNINSTALL",
    "CACHE",
    "LOCK",
    "UNLOCK",
    "RESET",
    "CHANGE",
    "START",
    "STOP",
    "KILL",
    "PURGE",
    "RELEASE",
    "SHOW",
    "USE",
    "BINLOG",
    "BACKUP",
    "SHUTDOWN",
];

/// What the statement did to the tables that are followed.
pub fn effects(query: &Query, followed: &Followed) -> Vec<Effect> {
    let tokens = tokens(&query.sql, query.sql_mode);
    let mut p = Parser { tokens: &tokens, followed, query };
    if p.eat("SET") && p.eat("STATEMENT") {
        // MariaDB: settings for one statement.
        let at = p.tokens.iter().position(|t| t.is("FOR"));
        p.tokens = &p.tokens[at.map_or(p.tokens.len(), |at| at + 1)..];
    } else {
        p.tokens = &tokens;
    }
    if p.tokens.first().is_none_or(|t| HARMLESS.iter().any(|w| t.is(w))) {
        return vec![];
    }
    if p.eat("TRUNCATE") {
        p.eat("TABLE");
        let why = "was emptied with TRUNCATE, and the log does not say which rows it had";
        return p.table().map_or(vec![], |t| p.lost(&[t], why));
    }
    if p.eat("DROP") {
        if p.eat_one(&["TABLE", "TABLES"]) {
            p.eat("IF EXISTS");
            let named = p.tables();
            return p.lost(&named, "was dropped and made again");
        }
        if p.eat_one(&["DATABASE", "SCHEMA"]) {
            p.eat("IF EXISTS");
            return database(&mut p);
        }
        // Temporary tables, indexes, views, users and so on.
        return vec![];
    }
    if p.eat("RENAME") {
        if !p.eat_one(&["TABLE", "TABLES"]) {
            return vec![];
        }
        p.eat("IF EXISTS");
        let mut named = vec![];
        while let Some(from) = p.table() {
            named.push(from);
            // MariaDB: how long to wait.
            while !p.tokens.is_empty() && !p.eat("TO") {
                p.tokens = &p.tokens[1..];
            }
            named.extend(p.table());
            if !p.sign(',') {
                break;
            }
        }
        return p.lost(&named, "was renamed, or another table took its name");
    }
    if p.eat("CREATE") {
        let replace = p.eat("OR REPLACE");
        if p.eat("TABLE") {
            // If it was there, nothing happened.
            let only_new = p.eat("IF NOT EXISTS");
            let named: Vec<_> = p.table().into_iter().filter(|_| !only_new).collect();
            return p.lost(&named, "was dropped and made again");
        }
        if replace && p.eat_one(&["DATABASE", "SCHEMA"]) {
            return database(&mut p);
        }
        return vec![];
    }
    if p.eat("ALTER") {
        p.eat("ONLINE");
        let ignore = p.eat("IGNORE");
        if !p.eat("TABLE") {
            return vec![];
        }
        p.eat("IF EXISTS");
        let Some(table) = p.table() else { return vec![] };
        let _ = p.eat("NOWAIT") || (p.eat("WAIT") && p.name().is_some());
        let Some(stream) = p.position(&table) else {
            // A partition may have changed places with a table that is followed.
            let swaps =
                p.tokens.iter().any(|t| t.is("EXCHANGE") || t.is("CONVERT") || t.is("RENAME"));
            let all = if swaps { p.mentioned() } else { vec![] };
            let why = "changed places with another table or a partition of one";
            return all.into_iter().map(|i| Effect::Lost(i, why.into())).collect();
        };
        let lost = |why: &str| vec![Effect::Lost(stream, why.into())];
        if ignore {
            return lost("was changed with ALTER IGNORE, which may drop rows");
        }
        let mut touched = vec![];
        for part in parts(p.tokens) {
            match alter(&mut Parser { tokens: part, ..p }) {
                Ok(more) => touched.extend(more),
                Err(why) => return lost(why),
            }
        }
        return vec![Effect::Altered(stream, touched, query.sql_mode & STRICT != 0)];
    }
    if p.eat("DELETE HISTORY") {
        // Rows of the past, which nobody follows.
        return vec![];
    }
    let words = ["INSERT", "REPLACE", "UPDATE", "DELETE", "LOAD", "WITH", "CALL", "SELECT", "DO"];
    if p.eat_one(&words) || p.sign('(') {
        // What the server itself writes about its own tables, and about those in memory, which are
        // empty after a restart.
        p.eat_one(&["IGNORE", "INTO", "FROM"]);
        p.eat_one(&["INTO", "FROM"]);
        let into = p.table();
        let own = into.as_ref().is_some_and(|t| t.database == "mysql");
        let emptied = tokens[0].is("DELETE") && p.tokens.is_empty();
        if own || (emptied && into.as_ref().is_some_and(|t| p.position(t).is_none())) {
            return vec![];
        }
        let table = into.map(|t| format!(" on {}.{}", t.database, t.name)).unwrap_or_default();
        let why = format!(
            "may have been changed by a statement{table} that was logged without its rows, because \
             its session had binlog_format set to STATEMENT or MIXED, or because that table is \
             versioned by numbers of transactions"
        );
        return (0..followed.tables.len()).map(|i| Effect::Lost(i, why.clone())).collect();
    }
    let why = "is part of a statement in the log that Elver does not know";
    p.mentioned().into_iter().map(|i| Effect::Lost(i, why.into())).collect()
}

fn database(p: &mut Parser) -> Vec<Effect> {
    let Some(name) = p.name() else { return vec![] };
    let of = |(i, t): (usize, &(String, String))| {
        p.same(&t.0, name).then(|| Effect::Lost(i, "was dropped with its database".into()))
    };
    p.followed.tables.iter().enumerate().filter_map(of).collect()
}

/// Splits at the commas that are not in brackets.
fn parts(tokens: &[Token]) -> Vec<&[Token]> {
    let mut depth = 0;
    let comma = |t: &Token| {
        depth += match t {
            Token::Sign('(') => 1,
            Token::Sign(')') => -1,
            _ => 0,
        };
        depth == 0 && *t == Token::Sign(',')
    };
    tokens.split(comma).collect()
}

const KEYS: [&str; 10] = [
    "INDEX",
    "KEY",
    "PRIMARY",
    "UNIQUE",
    "FULLTEXT",
    "SPATIAL",
    "VECTOR",
    "CONSTRAINT",
    "FOREIGN",
    "CHECK",
];

/// Options of a table, and ways to change it, which leave the rows alone.
const OPTIONS: [&str; 48] = [
    "ALGORITHM",
    "LOCK",
    "FORCE",
    "ENGINE",
    "COMMENT",
    "AUTO_INCREMENT",
    "ROW_FORMAT",
    "KEY_BLOCK_SIZE",
    "STATS_PERSISTENT",
    "STATS_AUTO_RECALC",
    "STATS_SAMPLE_PAGES",
    "COMPRESSION",
    "ENCRYPTION",
    "CHECKSUM",
    "TABLE_CHECKSUM",
    "MAX_ROWS",
    "MIN_ROWS",
    "AVG_ROW_LENGTH",
    "PACK_KEYS",
    "DELAY_KEY_WRITE",
    "DISABLE",
    "ENABLE",
    "WITH",
    "WITHOUT",
    "VALIDATE",
    "DATA",
    "TABLESPACE",
    "SECONDARY_ENGINE",
    "SECONDARY_LOAD",
    "SECONDARY_UNLOAD",
    "ENGINE_ATTRIBUTE",
    "SECONDARY_ENGINE_ATTRIBUTE",
    "INSERT_METHOD",
    "AUTOEXTEND_SIZE",
    "DEFAULT",
    "CHARACTER",
    "CHARSET",
    "COLLATE",
    "NOWAIT",
    "WAIT",
    "PAGE_COMPRESSED",
    "PAGE_COMPRESSION_LEVEL",
    "ENCRYPTED",
    "ENCRYPTION_KEY_ID",
    "TRANSACTIONAL",
    "PAGE_CHECKSUM",
    "SEQUENCE",
    "ITEF_QUOTING",
];

/// What one part of an `ALTER TABLE` did to the columns, or why its rows are not known any more.
fn alter(p: &mut Parser) -> Result<Vec<Touch>, &'static str> {
    const RENAMED: &str = "had a column renamed";
    const UNKNOWN: &str = "was changed in a way that Elver does not know";
    let Some(first) = p.tokens.first() else { return Ok(vec![]) };
    let has = |p: &Parser, word: &str| p.tokens.iter().any(|t| t.is(word));
    if p.eat("ADD") {
        if p.eat_one(&["PARTITION"]) {
            return Ok(vec![]);
        }
        if p.eat_one(&["SYSTEM", "PERIOD"]) {
            return Err("became a table that keeps its old rows");
        }
        if KEYS.iter().any(|k| p.tokens.first().is_some_and(|t| t.is(k))) {
            // A check of the table finds out too, but only if it is still there.
            return match has(p, "CASCADE") || (has(p, "ON") && has(p, "SET")) {
                true => Err("had a foreign key that changes rows without a trace in the log"),
                false => Ok(vec![]),
            };
        }
        p.eat("COLUMN");
        p.eat("IF NOT EXISTS");
        if p.sign('(') {
            let inside = p.tokens.strip_suffix(&[Token::Sign(')')]).ok_or(UNKNOWN)?;
            let mut all = vec![];
            for part in parts(inside) {
                let is_key = KEYS.iter().any(|k| part.first().is_some_and(|t| t.is(k)));
                match part.first().and_then(Token::name) {
                    _ if is_key => return Err(UNKNOWN),
                    Some(name) => all.push(Touch::Added(name.into(), Spot::Same)),
                    None => return Err(UNKNOWN),
                }
            }
            return Ok(all);
        }
        return p.name().map(|n| vec![Touch::Added(n.into(), p.spot())]).ok_or(UNKNOWN);
    }
    if p.eat("DROP") {
        if p.eat("PARTITION") {
            return Err("had a partition dropped, and the log does not say which rows it had");
        }
        if p.eat("SYSTEM") {
            return Err("stopped to keep its old rows");
        }
        if p.eat_one(&["INDEX", "KEY", "PRIMARY", "FOREIGN", "CONSTRAINT", "CHECK"]) {
            return Ok(vec![]);
        }
        p.eat("COLUMN");
        p.eat("IF EXISTS");
        return p.name().map(|n| vec![Touch::Dropped(n.into())]).ok_or(UNKNOWN);
    }
    if p.eat("MODIFY") {
        p.eat("COLUMN");
        p.eat("IF EXISTS");
        return p.name().map(|n| vec![Touch::Changed(n.into(), p.spot())]).ok_or(UNKNOWN);
    }
    if p.eat("CHANGE") {
        p.eat("COLUMN");
        p.eat("IF EXISTS");
        let (old, new) = p.name().zip(p.name()).ok_or(UNKNOWN)?;
        return match old.to_lowercase() == new.to_lowercase() {
            true => Ok(vec![Touch::Changed(new.into(), p.spot())]),
            false => Err(RENAMED),
        };
    }
    if p.eat("RENAME") {
        return match () {
            () if p.eat_one(&["INDEX", "KEY"]) => Ok(vec![]),
            () if p.eat("COLUMN") => Err(RENAMED),
            () => Err("was renamed, or another table took its name"),
        };
    }
    if p.eat("ALTER") {
        if p.eat_one(&["INDEX", "KEY", "CHECK", "CONSTRAINT"]) {
            return Ok(vec![]);
        }
        p.eat("COLUMN");
        return p.name().map(|n| vec![Touch::Default(n.into())]).ok_or(UNKNOWN);
    }
    if p.eat("CONVERT") {
        return match p.eat("TO CHARACTER SET") || p.eat("TO CHARSET") {
            true => Ok(vec![Touch::AllText]),
            false => Err("changed places with another table or a partition of one"),
        };
    }
    // Ways to divide the table anew keep all rows, or fail.
    let divides = ["PARTITION BY", "REMOVE PARTITIONING", "COALESCE PARTITION"];
    let same = ["REORGANIZE", "REBUILD", "OPTIMIZE", "ANALYZE", "CHECK"];
    if divides.iter().any(|w| p.eat(w)) || (p.eat_one(&same) && p.eat("PARTITION")) {
        return Ok(vec![]);
    }
    // `INDEX DIRECTORY`, and `UNION` of tables that only collect others.
    match OPTIONS.iter().any(|w| first.is(w)) || p.eat("INDEX DIRECTORY") {
        true => Ok(vec![]),
        false => Err(UNKNOWN),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seen(sql: &str) -> Vec<Effect> {
        seen_as(sql, 0, false)
    }

    fn seen_as(sql: &str, sql_mode: u64, foreign: bool) -> Vec<Effect> {
        let tables = [("db", "t"), ("db", "Käse"), ("other", "t")];
        let tables = tables.map(|(a, b)| (a.to_string(), b.to_string())).to_vec();
        let query = Query { database: "db", sql: sql.into(), sql_mode, foreign };
        effects(&query, &Followed { tables, ignores_case: false })
    }

    fn lost(sql: &str) -> Vec<usize> {
        let lost = |e: Effect| if let Effect::Lost(i, _) = e { i } else { panic!("{sql}: {e:?}") };
        seen(sql).into_iter().map(lost).collect()
    }

    fn touched(sql: &str) -> Vec<Touch> {
        match &seen(sql)[..] {
            [Effect::Altered(0, touched, false)] => touched.clone(),
            other => panic!("{sql}: {other:?}"),
        }
    }

    #[test]
    fn statements_that_leave_no_trace_of_rows() {
        for sql in [
            "TRUNCATE t",
            "truncate table db.t",
            "/* why */ TRUNCATE TABLE `db` . `t`",
            "-- why\nTRUNCATE t # so",
            "/*!50000 TRUNCATE*/ /*M!100100 TABLE */ t",
            "DROP TABLE IF EXISTS x, t /* generated by server */",
            "RENAME TABLE x TO y, t TO z",
            "RENAME TABLE x WAIT 5 TO t",
            "CREATE OR REPLACE TABLE t (a INT)",
            "CREATE TABLE t (a INT)",
            "ALTER IGNORE TABLE t ADD UNIQUE (a)",
            "ALTER TABLE t ENGINE = InnoDB, RENAME TO x",
            "ALTER TABLE t RENAME COLUMN a TO b",
            "ALTER TABLE t CHANGE a b INT",
            "ALTER TABLE t DROP PARTITION p0",
            "ALTER TABLE t TRUNCATE PARTITION ALL",
            "ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x",
            "ALTER TABLE x EXCHANGE PARTITION p0 WITH TABLE t",
            "ALTER TABLE t CONVERT PARTITION p0 TO TABLE x",
            "ALTER TABLE t IMPORT TABLESPACE",
            "ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES x (a) ON DELETE CASCADE",
            "ALTER TABLE t ADD CONSTRAINT c FOREIGN KEY (a) REFERENCES x (a) ON DELETE SET NULL",
            "ALTER TABLE t ADD SYSTEM VERSIONING",
            "ALTER TABLE t DROP SYSTEM VERSIONING",
            "ALTER TABLE t ORDER BY a",
            "ALTER TABLE t ADD (a INT, INDEX (a))",
            "SET STATEMENT max_statement_time = 1 FOR TRUNCATE t",
            "SHRINK TABLE t",
        ] {
            assert!(lost(sql).starts_with(&[0]), "{sql}");
        }
        assert_eq!(lost("DROP DATABASE IF EXISTS `other`"), [2]);
        assert_eq!(lost("CREATE OR REPLACE SCHEMA db"), [0, 1]);
        for sql in [
            "INSERT INTO x SELECT 1",
            "WITH a AS (SELECT 1) DELETE FROM x",
            "(SELECT f())",
            "DELETE FROM x WHERE a = 1",
            "DELETE FROM t",
        ] {
            assert_eq!(lost(sql), [0, 1, 2], "{sql}");
        }
    }

    #[test]
    fn statements_about_something_else() {
        for sql in [
            "",
            "CREATE INDEX i ON t (a)",
            "DROP INDEX i ON t",
            "DROP TEMPORARY TABLE t",
            "DROP TABLE x.t",
            "DROP VIEW t",
            "CREATE TEMPORARY TABLE t (a INT)",
            "CREATE TABLE IF NOT EXISTS t (a INT)",
            "CREATE TABLE x LIKE t",
            "CREATE OR REPLACE VIEW t AS SELECT 1",
            "CREATE TRIGGER x AFTER INSERT ON t FOR EACH ROW DELETE FROM x",
            "ALTER TABLE x DROP COLUMN t",
            "ALTER DATABASE db CHARACTER SET utf8mb4",
            "ANALYZE TABLE t",
            "GRANT SELECT ON t TO u",
            "SET PASSWORD FOR u = 'TRUNCATE t'",
            "RENAME USER t TO x",
            "TRUNCATE x /* t */",
            "SHRINK TABLE x",
            "DELETE FROM `db`.`x`",
            "INSERT INTO mysql.heartbeat VALUES (1)",
            "DELETE HISTORY FROM t BEFORE SYSTEM_TIME '2024-01-01'",
        ] {
            let seen = seen(sql);
            assert!(seen.is_empty(), "{sql}: {seen:?}");
        }
    }

    #[test]
    fn columns_that_changed() {
        let name = String::from;
        assert_eq!(
            touched(
                "ALTER TABLE `t` ADD COLUMN IF NOT EXISTS `a` INT COMMENT 'it''s, \\' (', DROP b, \
                 MODIFY COLUMN c DECIMAL(10, 2) AFTER b, CHANGE d D INT, ALTER e SET DEFAULT 5, \
                 ADD INDEX (a, c), ALGORITHM = INPLACE, LOCK NONE, ADD (`f` INT, g TEXT)"
            ),
            [
                Touch::Added(name("a"), Spot::Same),
                Touch::Dropped(name("b")),
                Touch::Changed(name("c"), Spot::After(name("b"))),
                Touch::Changed(name("D"), Spot::Same),
                Touch::Default(name("e")),
                Touch::Added(name("f"), Spot::Same),
                Touch::Added(name("g"), Spot::Same),
            ]
        );
        for sql in [
            "ALTER TABLE t",
            "ALTER ONLINE TABLE IF EXISTS t WAIT 5 ENGINE = InnoDB",
            "ALTER TABLE t ADD PARTITION (PARTITION p2 VALUES LESS THAN (30))",
            "ALTER TABLE t REORGANIZE PARTITION p0 INTO (PARTITION p1 VALUES LESS THAN (1))",
            "ALTER TABLE t PARTITION BY HASH (a) PARTITIONS 4",
            "ALTER TABLE t REMOVE PARTITIONING",
            "ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (a)",
            "ALTER TABLE t RENAME INDEX a TO b",
            "ALTER TABLE t ALTER INDEX a INVISIBLE, ALTER CHECK c NOT ENFORCED",
            "ALTER TABLE t DEFAULT CHARACTER SET = utf8mb4 COLLATE = utf8mb4_bin",
            "ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES x (a) ON DELETE RESTRICT",
        ] {
            assert_eq!(touched(sql), [], "{sql}");
        }
        assert_eq!(touched("ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4"), [Touch::AllText]);
        // A quoted name is never a keyword.
        assert_eq!(
            touched("ALTER TABLE t ADD `INDEX` INT"),
            [Touch::Added(name("INDEX"), Spot::Same)]
        );
        let strict = seen_as("ALTER TABLE \"t\" MODIFY \"a\" INT", STRICT | ANSI_QUOTES, false);
        assert_eq!(strict, [Effect::Altered(0, vec![Touch::Changed(name("a"), Spot::Same)], true)]);
        let sql = "ALTER TABLE t ADD a TEXT DEFAULT '\\', DROP b";
        for (mode, count) in [(0, 1), (NO_BACKSLASH_ESCAPES, 2)] {
            let seen = seen_as(sql, mode, false);
            assert!(
                matches!(&seen[..], [Effect::Altered(0, t, _)] if t.len() == count),
                "{seen:?}"
            );
        }
    }

    #[test]
    fn columns_are_moved_as_the_server_does() {
        let mut names = ["a", "b", "c"].map(String::from).to_vec();
        let sql =
            "ALTER TABLE t DROP b, ADD d INT FIRST, ADD e INT AFTER D, MODIFY a INT AFTER c, \
                   ADD (f INT), ADD COLUMN IF NOT EXISTS A INT FIRST, DROP IF EXISTS x, \
                   MODIFY c TEXT, ALTER c SET DEFAULT 'FIRST'";
        let repeated: Vec<bool> = touched(sql).iter().map(|t| t.repeat(&mut names)).collect();
        assert_eq!(names, ["d", "e", "c", "a", "f"]);
        assert_eq!(repeated, [true, true, true, true, true, false, false, true, false]);
    }

    #[test]
    fn names_in_other_letters() {
        assert_eq!(lost("DROP TABLE `Käse`"), [1]);
        assert_eq!(lost("DROP TABLE Käse"), [1]);
        assert!(lost("DROP TABLE `K\u{fffd}se`").is_empty());
        assert_eq!(seen_as("DROP TABLE `K\u{fffd}se`", 0, true).len(), 1);
    }

    #[test]
    fn parts_of_transactions() {
        for (sql, expected) in [
            ("BEGIN", Step::Begin),
            ("COMMIT", Step::Commit),
            ("ROLLBACK", Step::Rollback),
            ("SAVEPOINT `a``b`", Step::Savepoint("a`b".into())),
            ("ROLLBACK TO `a b`", Step::RollbackTo("a b".into())),
            ("ROLLBACK TO SAVEPOINT x", Step::RollbackTo("x".into())),
            ("XA START X'6f6e65',X'74776f',7", Step::XaBegin),
            ("XA END X'6f',X'',1", Step::XaEnd),
            ("XA COMMIT X'6f6e65',X'74776f',7", Step::XaCommit(xid_of(7, b"one", b"two"))),
            ("XA ROLLBACK X'6f',X'',1", Step::XaRollback(xid_of(1, b"o", b""))),
            ("CREATE TABLE `x` (\n  `a` int\n) START TRANSACTION", Step::Statement(true)),
            ("DROP TABLE x", Step::Statement(false)),
        ] {
            assert_eq!(step(sql), expected, "{sql}");
        }
    }
}
