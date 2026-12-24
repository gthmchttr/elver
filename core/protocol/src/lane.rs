//! Framing around the Arrow IPC stream that flows through a lane:
//!
//! ```text
//! "ELVR" | u32 token length | token | <Arrow IPC stream> | "ELVF" | u64 rows
//! ```
//!
//! Integers are little-endian. The trailer is what makes a lane complete: a source that crashes
//! closes its socket too, and that must never look like the end of the data.

use crate::{Error, ErrorClass, LaneSpec, Result};
use std::io::{self, Read, Write};
use std::path::Path;

const HEADER: &[u8; 4] = b"ELVR";
const TRAILER: &[u8; 4] = b"ELVF";
const MAX_TOKEN: usize = 256;

impl LaneSpec {
    /// `dir` must be private to the current user.
    pub fn new(dir: &Path, name: &str) -> io::Result<Self> {
        let mut raw = [0u8; 16];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut raw)?;
        let token = raw.iter().map(|b| format!("{b:02x}")).collect();
        Ok(Self { path: dir.join(name), token })
    }
}

/// For whatever a socket reports, on either side.
pub fn broken(why: impl std::fmt::Display) -> Error {
    Error::new(ErrorClass::LaneBroken, format!("lane broke: {why}"))
}

pub fn write_header(w: &mut impl Write, token: &str) -> io::Result<()> {
    w.write_all(HEADER)?;
    w.write_all(&(token.len() as u32).to_le_bytes())?;
    w.write_all(token.as_bytes())
}

pub fn read_header(r: &mut impl Read, expected: &str) -> Result<()> {
    let bad = || Error::fatal("lane rejected: peer did not present the expected token");
    let (mut magic, mut len) = ([0u8; 4], [0u8; 4]);
    r.read_exact(&mut magic).map_err(broken)?;
    r.read_exact(&mut len).map_err(broken)?;
    let len = u32::from_le_bytes(len) as usize;
    if &magic != HEADER || len > MAX_TOKEN {
        return Err(bad());
    }
    let mut token = vec![0; len];
    r.read_exact(&mut token).map_err(broken)?;
    if token == expected.as_bytes() {
        Ok(())
    } else {
        Err(bad())
    }
}

pub fn write_trailer(w: &mut impl Write, rows: u64) -> io::Result<()> {
    w.write_all(TRAILER)?;
    w.write_all(&rows.to_le_bytes())
}

/// Confirms the source finished on purpose and that every row it sent arrived.
pub fn read_trailer(r: &mut impl Read, received: u64) -> Result<()> {
    let mut buf = [0u8; 12];
    r.read_exact(&mut buf).map_err(|_| broken(format!("it ended early after {received} rows")))?;
    let sent = u64::from_le_bytes(buf[4..].try_into().expect("8 bytes"));
    if &buf[..4] != TRAILER {
        return Err(broken("missing trailer"));
    }
    if sent != received {
        return Err(broken(format!("lost rows: {sent} sent, {received} received")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trailer_detects_truncation_and_lost_rows() {
        let mut buf = vec![];
        write_trailer(&mut buf, 10).unwrap();
        assert!(read_trailer(&mut &buf[..], 10).is_ok());
        assert!(read_trailer(&mut &buf[..], 9).is_err());
        for n in 0..buf.len() {
            assert!(read_trailer(&mut &buf[..n], 10).is_err(), "accepted {n} bytes");
        }
    }

    #[test]
    fn header_rejects_wrong_token_and_absurd_length() {
        let mut buf = vec![];
        write_header(&mut buf, "secret").unwrap();
        assert!(read_header(&mut &buf[..], "secret").is_ok());
        assert!(read_header(&mut &buf[..], "other").is_err());
        assert!(read_header(&mut &b"ELVR\xff\xff\xff\xff"[..], "secret").is_err());
    }
}
