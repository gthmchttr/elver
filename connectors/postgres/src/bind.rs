//! What ties a login to the TLS connection it is made over.

/// The hash of the server's certificate that ties a SCRAM login to this TLS connection. `None` if
/// the certificate's signature names no hash that both sides would agree on.
pub fn end_point(certificate: &[u8]) -> Option<Vec<u8>> {
    use aws_lc_rs::digest::{digest, SHA256, SHA384, SHA512};
    // Certificate ::= SEQUENCE { contents SEQUENCE, algorithm SEQUENCE { OID, ... }, ... }
    let (certificate_body, _) = der(certificate)?;
    let (_, rest) = der(certificate_body)?;
    let (algorithm, _) = der(rest)?;
    let (oid, _) = der(algorithm)?;
    let hash = match oid {
        // md5, sha1 and sha256 with RSA: anything weaker than SHA-256 is replaced by it.
        [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 1, 1, 4 | 5 | 11] => &SHA256,
        [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 1, 1, 12] => &SHA384,
        [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 1, 1, 13] => &SHA512,
        // ECDSA with SHA-256, SHA-384 and SHA-512.
        [0x2a, 0x86, 0x48, 0xce, 0x3d, 4, 3, 2] => &SHA256,
        [0x2a, 0x86, 0x48, 0xce, 0x3d, 4, 3, 3] => &SHA384,
        [0x2a, 0x86, 0x48, 0xce, 0x3d, 4, 3, 4] => &SHA512,
        _ => return None,
    };
    Some(digest(hash, certificate).as_ref().to_vec())
}

/// The contents of the first DER value, and what follows it.
fn der(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let first = usize::from(*bytes.get(1)?);
    let (length, start) = if first < 0x80 {
        (first, 2)
    } else {
        let count = first & 0x7f;
        let digits = bytes.get(2..2 + count).filter(|_| (1..=4).contains(&count))?;
        (digits.iter().fold(0, |n, b| n << 8 | usize::from(*b)), 2 + count)
    };
    Some((bytes.get(start..start + length)?, &bytes[start + length..]))
}
