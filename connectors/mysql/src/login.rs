//! What each way to log in wants to see of the password. None of it goes over the network readable,
//! unless the connection itself is safe.

use aws_lc_rs::digest::{digest, Digest, SHA1_FOR_LEGACY_USE_ONLY, SHA256};
use aws_lc_rs::rsa::{OaepPublicEncryptingKey, PublicEncryptingKey, OAEP_SHA1_MGF1SHA1};
use aws_lc_rs::signature::Ed25519KeyPair;
use aws_lc_rs::{pbkdf2, rand};
use ed25519_dalek::hazmat::{raw_sign, ExpandedSecretKey};
use ed25519_dalek::VerifyingKey;
use elver_sdk::{Error, Result};
use rustls_pki_types::{pem::PemObject, SubjectPublicKeyInfoDer};
use sha2::{Digest as _, Sha512};
use std::num::NonZeroU32;

fn failed(what: &str) -> Error {
    Error::fatal(format!("could not log in: {what}"))
}

fn hash(algorithm: &'static aws_lc_rs::digest::Algorithm, parts: &[&[u8]]) -> Digest {
    digest(algorithm, &parts.concat())
}

fn xor(a: &[u8], b: &[u8]) -> Vec<u8> {
    a.iter().zip(b.iter().cycle()).map(|(a, b)| a ^ b).collect()
}

/// `mysql_native_password`
pub fn native(password: &[u8], nonce: &[u8]) -> Vec<u8> {
    let sha1 = &SHA1_FOR_LEGACY_USE_ONLY;
    let once = hash(sha1, &[password]);
    let twice = hash(sha1, &[once.as_ref()]);
    xor(once.as_ref(), hash(sha1, &[nonce, twice.as_ref()]).as_ref())
}

/// `caching_sha2_password`, if the server remembers the password from an earlier login.
pub fn cached(password: &[u8], nonce: &[u8]) -> Vec<u8> {
    let once = hash(&SHA256, &[password]);
    let twice = hash(&SHA256, &[once.as_ref()]);
    xor(once.as_ref(), hash(&SHA256, &[twice.as_ref(), nonce]).as_ref())
}

/// The whole password, for whoever has the private key to this public one.
pub fn sealed(password: &[u8], nonce: &[u8], pem: &[u8]) -> Result<Vec<u8>> {
    let der = SubjectPublicKeyInfoDer::from_pem_slice(pem)
        .map_err(|_| failed("the server's public key is unreadable"))?;
    let key = PublicEncryptingKey::from_der(&der).ok();
    let key = key.and_then(|key| OaepPublicEncryptingKey::new(key).ok());
    let key = key.ok_or_else(|| failed("the server's public key cannot be used"))?;
    let mut sealed = vec![0; key.ciphertext_size()];
    let secret = xor(&[password, &[0]].concat(), nonce);
    let sealed = key
        .encrypt(&OAEP_SHA1_MGF1SHA1, &secret, &mut sealed, None)
        .map_err(|_| failed("the password is too long for the server's public key; use TLS"))?;
    Ok(sealed.to_vec())
}

/// `client_ed25519` of MariaDB: a signature as in RFC 8032, but with the hash of the password where
/// libraries expect that of 32 random bytes.
pub fn ed25519(password: &[u8], nonce: &[u8]) -> Vec<u8> {
    let key = ExpandedSecretKey::from_bytes(&Sha512::digest(password).into());
    let public = VerifyingKey::from(&key);
    raw_sign::<Sha512>(&key, nonce, &public).to_bytes().to_vec()
}

/// `parsec` of MariaDB. `salt` is how the server stores the password: `P`, how often to hash it as
/// a power of two, and the salt itself.
pub fn parsec(password: &[u8], nonce: &[u8], salt: &[u8]) -> Result<Vec<u8>> {
    let [b'P', factor @ 0..=10, salt @ ..] = salt else {
        return Err(failed("the server wants a kind of `parsec` that is not known"));
    };
    let rounds = NonZeroU32::new(1024 << factor).expect("not zero");
    let mut seed = [0; 32];
    pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA512, rounds, salt, password, &mut seed);
    let key = Ed25519KeyPair::from_seed_unchecked(&seed).map_err(|_| failed("no key"))?;
    let mut mine = [0; 32];
    rand::fill(&mut mine).map_err(|_| failed("no random numbers"))?;
    let signature = key.sign(&[nonce, &mine].concat());
    Ok([&mine, signature.as_ref()].concat())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_answers() {
        // SHA1(p) XOR SHA1(nonce + SHA1(SHA1(p))), worked out with another program.
        let nonce: Vec<u8> = (1..=20).collect();
        let hex = |b: Vec<u8>| b.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(native(b"secret", &nonce).len(), 20);
        assert_eq!(cached(b"secret", &nonce).len(), 32);
        assert_eq!(hex(native(b"secret", &nonce)), "b32bb3a583e1340c0a1108d58b1be49781ad8c2f");
        assert_eq!(
            hex(cached(b"secret", &nonce)),
            "746ebe205d56a0707acb3e796e834e0dd7b1d61743b26bd5202c7a623230c7c9"
        );
        assert!(parsec(b"", &[], b"X").is_err());
        assert!(sealed(b"", &[1], b"TWFu").is_err());
    }
}
