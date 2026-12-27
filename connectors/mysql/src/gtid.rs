//! Global transaction ids. They name a transaction in the same way on every server that has it,
//! so that a position can be found again on another one.

use crate::wire::{garbled, Values, Version};
use elver_sdk::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::str::FromStr;

/// Everything that a reader has seen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Gtid {
    MySql(Set),
    MariaDb(Last),
}

impl Display for Gtid {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MySql(set) => set.fmt(f),
            Self::MariaDb(last) => last.fmt(f),
        }
    }
}

/// The id of one transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Id {
    MySql { source: Source, number: u64 },
    MariaDb { domain: u32, server: u32, number: u64 },
}

/// Where a transaction was first committed: a server, and a tag that its user may have set.
pub type Source = ([u8; 16], String);

impl Gtid {
    pub fn add(&mut self, id: &Id) -> Result<()> {
        match (self, id) {
            (Self::MySql(set), Id::MySql { source, number }) => set.add(source, *number),
            (Self::MariaDb(last), Id::MariaDb { domain, server, number }) => {
                last.0.insert(*domain, (*server, *number));
            }
            _ => return Err(garbled()),
        }
        Ok(())
    }
}

macro_rules! as_text {
    ($ty:ty) => {
        impl Serialize for $ty {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.collect_str(self)
            }
        }
        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                String::deserialize(d)?.parse().map_err(serde::de::Error::custom)
            }
        }
    };
}

as_text!(Set);
as_text!(Last);

/// Transactions of MySQL, written as `uuid:1-5:7:tag:1-3,uuid:1`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Set(BTreeMap<Source, Vec<(u64, u64)>>);

impl Set {
    fn add(&mut self, source: &Source, number: u64) {
        if !self.0.contains_key(source) {
            self.0.insert(source.clone(), vec![]);
        }
        let Some(ranges) = self.0.get_mut(source) else { return };
        // The first range that does not end before it.
        let at = ranges.partition_point(|r| r.1 + 1 < number);
        match ranges.get_mut(at) {
            Some((from, to)) if number + 1 >= *from => {
                *from = number.min(*from);
                *to = number.max(*to);
                if ranges.get(at + 1).is_some_and(|next| next.0 == ranges[at].1 + 1) {
                    ranges[at].1 = ranges.remove(at + 1).1;
                }
            }
            _ => ranges.insert(at, (number, number)),
        }
    }

    pub fn remove(&mut self, id: &Id) {
        let Id::MySql { source, number } = id else { return };
        let Some(ranges) = self.0.get_mut(source) else { return };
        let Some(at) = ranges.iter().position(|r| (r.0..=r.1).contains(number)) else { return };
        let (from, to) = ranges.remove(at);
        for part in [(number + 1, to), (from, number - 1)] {
            if part.0 <= part.1 {
                ranges.insert(at, part);
            }
        }
        if ranges.is_empty() {
            self.0.remove(source);
        }
    }

    /// As a replica sends it to its source.
    pub fn encode(&self, version: Version) -> Vec<u8> {
        let tagged = version.number >= (8, 3, 0) && self.0.keys().any(|(_, tag)| !tag.is_empty());
        let count = self.0.len() as u64;
        let mut out = match tagged {
            true => (1 << 56 | count << 8 | 1).to_le_bytes().to_vec(),
            false => count.to_le_bytes().to_vec(),
        };
        for ((server, tag), ranges) in &self.0 {
            out.extend(server);
            if tagged {
                out.push((tag.len() as u8) << 1);
                out.extend(tag.bytes());
            }
            out.extend((ranges.len() as u64).to_le_bytes());
            for (from, to) in ranges {
                out.extend(from.to_le_bytes());
                out.extend((to + 1).to_le_bytes());
            }
        }
        out
    }
}

impl Display for Set {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        for (i, ((server, tag), ranges)) in self.0.iter().enumerate() {
            f.write_str(if i > 0 { "," } else { "" })?;
            for (i, byte) in server.iter().enumerate() {
                f.write_str(if matches!(i, 4 | 6 | 8 | 10) { "-" } else { "" })?;
                write!(f, "{byte:02x}")?;
            }
            if !tag.is_empty() {
                write!(f, ":{tag}")?;
            }
            for (from, to) in ranges {
                write!(f, ":{from}")?;
                if to > from {
                    write!(f, "-{to}")?;
                }
            }
        }
        Ok(())
    }
}

fn uuid(text: &str) -> Option<[u8; 16]> {
    let mut out = [0; 16];
    let mut digits = text.chars().filter(|c| *c != '-').map(|c| c.to_digit(16));
    for byte in &mut out {
        *byte = (digits.next()?? << 4 | digits.next()??) as u8;
    }
    digits.next().is_none().then_some(out)
}

impl FromStr for Set {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        let mut set = Self::default();
        for part in text.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let mut fields = part.split(':');
            let server = fields.next().and_then(uuid).ok_or_else(garbled)?;
            let mut source = (server, String::new());
            for field in fields {
                if field.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') {
                    source.1 = field.to_string();
                    continue;
                }
                let (from, to) = field.split_once('-').unwrap_or((field, field));
                let number = |n: &str| n.parse().ok().filter(|n| (1..u64::MAX).contains(n));
                let range = number(from).zip(number(to)).filter(|(from, to)| from <= to);
                set.0.entry(source.clone()).or_default().push(range.ok_or_else(garbled)?);
            }
        }
        for ranges in set.0.values_mut() {
            ranges.sort_unstable();
        }
        Ok(set)
    }
}

/// The last transaction of each domain of MariaDB, written as `0-1-100,1-1-7`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Last(BTreeMap<u32, (u32, u64)>);

impl Last {
    /// Whether some transaction of these is not among the others.
    pub fn is_ahead_of(&self, other: &Self) -> bool {
        self.0.iter().any(|(domain, (_, n))| other.0.get(domain).is_none_or(|(_, m)| m < n))
    }
}

impl Display for Last {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        for (i, (domain, (server, number))) in self.0.iter().enumerate() {
            let comma = if i > 0 { "," } else { "" };
            write!(f, "{comma}{domain}-{server}-{number}")?;
        }
        Ok(())
    }
}

impl FromStr for Last {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        let one = |part: &str| {
            let mut numbers = part.split('-');
            let domain = numbers.next()?.parse().ok()?;
            let server = numbers.next()?.parse().ok()?;
            Some((domain, (server, numbers.next()?.parse().ok()?)))
        };
        let parts = text.split(',').map(str::trim).filter(|p| !p.is_empty());
        parts.map(|p| one(p).ok_or_else(garbled)).collect::<Result<_>>().map(Self)
    }
}

// Events that start a transaction.

/// MySQL's, of the kind that all versions write.
pub fn plain(body: &[u8]) -> Result<Id> {
    let mut values = Values(body);
    values.take(1)?;
    let source = (values.array()?, String::new());
    Ok(Id::MySql { source, number: u64::from_le_bytes(values.array()?) })
}

/// A number whose first byte says, by the ones it ends in, how many follow.
fn packed(values: &mut Values) -> Result<u64> {
    let [first] = values.array()?;
    let more = first.trailing_ones() as usize;
    let mut bytes = [0; 8];
    if more == 8 {
        return Ok(u64::from_le_bytes(values.array()?));
    }
    bytes[0] = first;
    bytes[1..=more].copy_from_slice(values.take(more)?);
    Ok(u64::from_le_bytes(bytes) >> (more + 1))
}

/// One with a tag, which has its fields numbered.
pub fn tagged(body: &[u8]) -> Result<Id> {
    let mut values = Values(body);
    // The version of the format, how long it all is, and the last field that a reader must know.
    for _ in 0..3 {
        packed(&mut values)?;
    }
    let (mut server, mut number, mut tag) = ([0; 16], 0, None);
    while tag.is_none() {
        match packed(&mut values)? {
            0 => drop(packed(&mut values)?),
            1 => {
                for byte in &mut server {
                    *byte = packed(&mut values)?.try_into().map_err(|_| garbled())?;
                }
            }
            // The lowest bit is the sign.
            2 => number = packed(&mut values)? >> 1,
            3 => {
                let length = packed(&mut values)?;
                let text = values.take(usize::try_from(length).map_err(|_| garbled())?)?;
                tag = Some(String::from_utf8(text.to_vec()).map_err(|_| garbled())?);
            }
            _ => return Err(garbled()),
        }
    }
    let tag = tag.filter(|t| t.len() <= 32).ok_or_else(garbled)?;
    Ok(Id::MySql { source: (server, tag), number })
}

/// What MariaDB says about a transaction before it.
pub struct Start {
    pub id: Id,
    /// One statement only, which nothing ends.
    pub alone: bool,
    /// Only the start or the failed end of an `ALTER TABLE`.
    pub no_change: bool,
}

pub fn maria(body: &[u8], server: u32) -> Result<Start> {
    let mut values = Values(body);
    let number = u64::from_le_bytes(values.array()?);
    let domain = u32::from_le_bytes(values.array()?);
    let [flags] = values.array()?;
    if flags & 2 != 0 {
        values.take(8)?;
    }
    if flags & (64 | 128) != 0 {
        values.take(4)?;
        let [a, b] = values.array()?;
        values.take(usize::from(a) + usize::from(b))?;
    }
    let extra = values.0.first().copied().unwrap_or(0);
    Ok(Start {
        id: Id::MariaDb { domain, server, number },
        alone: flags & 1 != 0,
        no_change: extra & (2 | 8) != 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Flavour;

    const UUID: &str = "00307e83-01e0-11f2-bdd7-1e8472f8a82c";

    fn set(text: &str) -> Set {
        text.replace('U', UUID).parse().unwrap()
    }

    fn id(number: u64, tag: &str) -> Id {
        Id::MySql { source: (uuid(UUID).unwrap(), tag.into()), number }
    }

    #[test]
    fn sets_grow_and_shrink() {
        let mut all = Gtid::MySql(set("U:5"));
        for n in [7, 3, 4, 1, 10, 6, 6, 2] {
            all.add(&id(n, "")).unwrap();
        }
        all.add(&id(1, "x")).unwrap();
        assert_eq!(all.to_string(), format!("{UUID}:1-7:10,{UUID}:x:1"));
        let Gtid::MySql(mut all) = all else { unreachable!() };
        for n in [4, 1, 10, 7, 20] {
            all.remove(&id(n, ""));
        }
        all.remove(&id(1, "x"));
        assert_eq!(all, set("U:2-3:5-6"));
        assert!(Gtid::MySql(all).add(&Id::MariaDb { domain: 0, server: 1, number: 1 }).is_err());

        // Against a slow and simple way.
        let (mut fast, mut slow) = (Set::default(), std::collections::BTreeSet::new());
        let mut n = 1u64;
        for _ in 0..2000 {
            n = n * 48_271 % 2_147_483_647;
            let number = n % 40 + 1;
            if n / 40 % 3 == 0 {
                fast.remove(&id(number, ""));
                slow.remove(&number);
            } else {
                fast.add(&(uuid(UUID).unwrap(), String::new()), number);
                slow.insert(number);
            }
            let text: Vec<_> = slow.iter().map(|n| format!(":{n}")).collect();
            let text = if text.is_empty() { String::new() } else { format!("U{}", text.concat()) };
            let flat = |s: &Set| -> Vec<u64> {
                s.0.values().flatten().flat_map(|(a, b)| *a..=*b).collect()
            };
            assert_eq!(flat(&fast), flat(&set(&text)));
            assert!(fast
                .0
                .values()
                .flatten()
                .zip(fast.0.values().flatten().skip(1))
                .all(|(a, b)| a.1 + 1 < b.0));
        }
    }

    #[test]
    fn sets_are_written_as_the_server_does() {
        let version = |b, c| Version { flavour: Flavour::MySql, number: (8, b, c) };
        let hex = |bytes: Vec<u8>| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        // What MySQL 8.4 has at the start of a file.
        let all = set("U:1-53:a:1-3,\nU:some_tag:1");
        assert_eq!(
            hex(all.encode(version(4, 0))),
            "010300000000000100307e8301e011f2bdd71e8472f8a82c0001000000000000000100000000000000\
             360000000000000000307e8301e011f2bdd71e8472f8a82c0261010000000000000001000000000000\
             00040000000000000000307e8301e011f2bdd71e8472f8a82c10736f6d655f74616701000000000000\
             0001000000000000000200000000000000"
        );
        let old = hex(set("U:1-5").encode(version(0, 30)));
        assert!(old.starts_with("0100000000000000") && old.ends_with("0600000000000000"));
        let json = serde_json::to_string(&Gtid::MySql(all.clone())).unwrap();
        assert_eq!(serde_json::from_str::<Gtid>(&json).unwrap(), Gtid::MySql(all));
        for bad in ["x:1", "U", "U:0", "U:5-3", "U:1-", "U:18446744073709551615"] {
            let bad = bad.replace('U', UUID).parse::<Set>();
            assert!(bad.is_err() || bad.is_ok_and(|s| s.0.is_empty()));
        }
    }

    #[test]
    fn events_name_their_transaction() {
        let bytes = |hex: &str| -> Vec<u8> {
            (0..hex.len() / 2)
                .map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap())
                .collect()
        };
        let old = bytes("0000307e8301e011f2bdd71e8472f8a82c3500000000000000022f");
        assert_eq!(plain(&old).unwrap(), id(53, ""));
        let new = bytes(
            "027c000000020060fc0d0202810322c903f5025d033c1102e4e103a1025804040610736f6d655f746167\
             08bc0acc0c7f",
        );
        assert_eq!(tagged(&new).unwrap(), id(1, "some_tag"));
        for length in 0..41 {
            assert!(tagged(&new[..length]).is_err());
        }
        assert_eq!(packed(&mut Values(&[0xff, 1, 0, 0, 0, 0, 0, 0, 1])).unwrap(), 1 << 56 | 1);

        let start = maria(&bytes("3c0000000000000000000000290200000000000"), 1).unwrap();
        assert!(start.alone && start.no_change);
        assert_eq!(start.id, Id::MariaDb { domain: 0, server: 1, number: 60 });
        let start =
            maria(&bytes("0900000000000000010000004c0700000003036f6e6574776f01ff"), 2).unwrap();
        assert!(!start.alone && !start.no_change);
        let mut last = Gtid::MariaDb("0-1-5, 3-1-1".parse().unwrap());
        last.add(&start.id).unwrap();
        assert_eq!(last.to_string(), "0-1-5,1-2-9,3-1-1");
        assert!("0-1".parse::<Last>().is_err());
    }
}
