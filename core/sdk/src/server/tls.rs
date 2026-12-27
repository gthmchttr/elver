//! Encryption, with the meaning every Postgres client gives to `sslmode`.

use super::{Server, Tls};
use crate::{Error, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{verify_server_name, WebPkiServerVerifier};
use rustls::crypto::{aws_lc_rs::default_provider, CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use std::path::Path;
use std::sync::Arc;

/// `protocol` is the name that some systems want to hear before they talk. With `old`, certificates
/// that nobody checks may be of the first version.
pub fn config(server: &Server, protocol: Option<&[u8]>, old: bool) -> Result<ClientConfig> {
    let provider = Arc::new(default_provider());
    let failed = |e: rustls::Error| Error::config(format!("TLS cannot be set up: {e}"));
    let verifier = Arc::new(Verifier::new(server, provider.clone(), old)?);
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(failed)?
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    let mut config = match &server.client_cert {
        Some((cert, key)) => {
            let key = PrivateKeyDer::from_pem_file(key)
                .map_err(|e| Error::config(format!("cannot read sslkey {}: {e}", key.display())))?;
            builder.with_client_auth_cert(certificates(cert, "sslcert")?, key).map_err(failed)?
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = protocol.into_iter().map(<[u8]>::to_vec).collect();
    Ok(config)
}

fn certificates(path: &Path, setting: &str) -> Result<Vec<CertificateDer<'static>>> {
    let bad = |e: String| Error::config(format!("cannot read {setting} {}: {e}", path.display()));
    let found = CertificateDer::pem_file_iter(path).map_err(|e| bad(e.to_string()))?;
    let found = found.collect::<Result<Vec<_>, _>>().map_err(|e| bad(e.to_string()))?;
    if found.is_empty() {
        return Err(bad("it holds no certificate".into()));
    }
    Ok(found)
}

/// Checks as much of the server's certificate as the mode asks for.
#[derive(Debug)]
struct Verifier {
    mode: Tls,
    /// Only for the modes that check anything.
    chain: Option<Arc<WebPkiServerVerifier>>,
    /// The authorities named by the user. Servers often show a certificate that signs
    /// itself, and naming that very certificate means trusting it.
    named: Vec<CertificateDer<'static>>,
    algorithms: WebPkiSupportedAlgorithms,
    /// Accept certificates that cannot be read, because they are of the first version. Only if they
    /// are not checked.
    old: bool,
}

impl Verifier {
    fn new(server: &Server, provider: Arc<CryptoProvider>, old: bool) -> Result<Self> {
        let algorithms = provider.signature_verification_algorithms;
        let mode = server.tls;
        if !matches!(mode, Tls::VerifyCa | Tls::VerifyFull) {
            return Ok(Self { mode, chain: None, named: vec![], algorithms, old });
        }
        let mut roots = RootCertStore::empty();
        let named = match &server.root_cert {
            Some(path) => certificates(path, "sslrootcert")?,
            None => vec![],
        };
        if named.is_empty() {
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        } else {
            roots.add_parsable_certificates(named.iter().cloned());
        }
        if roots.is_empty() {
            return Err(Error::config(
                "no trusted certificate authorities found on this machine; set sslrootcert",
            ));
        }
        let chain = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .map_err(|e| Error::config(format!("TLS cannot be set up: {e}")))?;
        Ok(Self { mode, chain: Some(chain), named, algorithms, old: false })
    }

    fn read(
        &self,
        checked: Result<HandshakeSignatureValid, rustls::Error>,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        match checked {
            Err(rustls::Error::InvalidCertificate(CertificateError::Other(why)))
                if self.old && why.0.to_string() == "UnsupportedCertVersion" =>
            {
                Ok(HandshakeSignatureValid::assertion())
            }
            checked => checked,
        }
    }
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let Some(chain) = &self.chain else { return Ok(ServerCertVerified::assertion()) };
        if self.named.iter().any(|c| c == end_entity) {
            if self.mode == Tls::VerifyFull {
                verify_server_name(&ParsedCertificate::try_from(end_entity)?, server_name)?;
            }
            return Ok(ServerCertVerified::assertion());
        }
        match chain.verify_server_cert(end_entity, intermediates, server_name, ocsp, now) {
            // The chain is checked before the name.
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) if self.mode == Tls::VerifyCa => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.read(rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.read(rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms))
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}
