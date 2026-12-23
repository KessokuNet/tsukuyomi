//! The serving side of TLS: present this host's certificate and require the client's.
//!
//! The WebSocket listener is mutual TLS, not just TLS. A tool host runs the caller's
//! commands, so the certificate a client presents is the authorization to do that: it must
//! chain to the configured client CA, and a client without one fails the handshake before a
//! single frame is read. This host's own certificate is what the client verifies in turn.

use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use tokio_rustls::TlsAcceptor;

use crate::config::WebSocketTls;

/// The mTLS acceptor `[websocket.tls]` describes, reading its files now.
///
/// The crypto provider is named explicitly: this workspace links rustls with
/// `aws_lc_rs`, and a process with more than one provider compiled in would panic on the
/// default lookup.
pub fn acceptor(tls: &WebSocketTls) -> stable_eyre::Result<TlsAcceptor> {
    let chain = certificates(&tls.cert_file)?;
    let key = private_key(&tls.key_file)?;
    let mut clients = rustls::RootCertStore::empty();
    for certificate in certificates(&tls.client_ca_file)? {
        clients.add(certificate).map_err(|error| {
            stable_eyre::eyre::eyre!(
                "{} is not a usable client CA: {error}",
                tls.client_ca_file.display()
            )
        })?;
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(clients), Arc::clone(&provider))
            .build()
            .map_err(|error| {
                stable_eyre::eyre::eyre!(
                    "{} cannot verify clients: {error}",
                    tls.client_ca_file.display()
                )
            })?;
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// The certificates in a PEM file, in order.
fn certificates(path: &Path) -> stable_eyre::Result<Vec<CertificateDer<'static>>> {
    let bytes = std::fs::read(path)
        .map_err(|error| stable_eyre::eyre::eyre!("{}: {error}", path.display()))?;
    let certificates: Vec<_> = rustls_pemfile::certs(&mut bytes.as_slice())
        .collect::<std::result::Result<_, _>>()
        .map_err(|error| stable_eyre::eyre::eyre!("{}: {error}", path.display()))?;
    if certificates.is_empty() {
        return Err(stable_eyre::eyre::eyre!(
            "{} holds no certificate",
            path.display()
        ));
    }
    Ok(certificates)
}

/// The first private key in a PEM file.
fn private_key(path: &Path) -> stable_eyre::Result<PrivateKeyDer<'static>> {
    let bytes = std::fs::read(path)
        .map_err(|error| stable_eyre::eyre::eyre!("{}: {error}", path.display()))?;
    rustls_pemfile::private_key(&mut bytes.as_slice())
        .map_err(|error| stable_eyre::eyre::eyre!("{}: {error}", path.display()))?
        .ok_or_else(|| stable_eyre::eyre::eyre!("{} holds no private key", path.display()))
}
