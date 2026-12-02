use std::sync::Arc;

use rustls::RootCertStore;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::error::TransportError;

/// Builds a [`TlsAcceptor`] from a certificate chain and private key using `rustls`'s `ring` provider.
pub fn server_tls_acceptor(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<TlsAcceptor, TransportError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Builds a [`TlsConnector`] trusting the supplied root certificates using `rustls`'s `ring` provider.
pub fn client_tls_connector(roots: RootCertStore) -> Result<TlsConnector, TransportError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

/// Parses a DNS name or IP string into a [`ServerName`].
pub fn parse_server_name(host: &str) -> Result<ServerName<'static>, TransportError> {
    ServerName::try_from(host.to_owned())
        .map_err(|_| TransportError::InvalidServerName(host.to_owned()))
}

/// Generated self-signed TLS identity for local development and testing.
#[cfg(feature = "self-signed")]
pub struct SelfSignedIdentity {
    /// DER-encoded X.509 certificate.
    pub certificate: CertificateDer<'static>,
    /// Configured [`TlsAcceptor`] using this certificate.
    pub acceptor: TlsAcceptor,
}

#[cfg(feature = "self-signed")]
impl SelfSignedIdentity {
    /// Builds a [`TlsConnector`] that trusts this self-signed certificate.
    pub fn client_connector(&self) -> Result<TlsConnector, TransportError> {
        let mut roots = RootCertStore::empty();
        roots.add(self.certificate.clone())?;
        client_tls_connector(roots)
    }
}

/// Generates a self-signed TLS certificate and [`TlsAcceptor`] for the given SANs (e.g. `["localhost"]`).
#[cfg(feature = "self-signed")]
pub fn generate_self_signed_tls(
    subject_alt_names: impl Into<Vec<String>>,
) -> Result<SelfSignedIdentity, TransportError> {
    use rustls::pki_types::PrivatePkcs8KeyDer;

    let certified = rcgen::generate_simple_self_signed(subject_alt_names.into())
        .map_err(|e| TransportError::CertGen(e.to_string()))?;
    let certificate: CertificateDer<'static> = certified.cert.der().clone();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        certified.key_pair.serialize_der(),
    ));
    let acceptor = server_tls_acceptor(vec![certificate.clone()], key)?;
    Ok(SelfSignedIdentity {
        certificate,
        acceptor,
    })
}
