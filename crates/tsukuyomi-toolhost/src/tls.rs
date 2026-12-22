//! The client's side of TLS: which certificate to trust, and which identity to present.
//!
//! A `wss://` tool host is checked against `ca_file` when one is named (a private CA, as a
//! tool server on your own network has) and the public roots otherwise. `cert_file` and
//! `key_file` are the client's own certificate and key, presented when the host asks for a
//! client certificate (mTLS) — both or neither, never one alone. Only paths live in this
//! configuration; the files are read at connect time and never logged.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::error::{Error, Result};

/// Where a `wss://` client's trust roots and identity live.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientTls {
    /// The CA certificate(s) the host's certificate is checked against. Absent: the
    /// public roots.
    pub ca_file: Option<PathBuf>,
    /// The client certificate to present, with `key_file`.
    pub cert_file: Option<PathBuf>,
    /// The client certificate's private key.
    pub key_file: Option<PathBuf>,
}

impl ClientTls {
    /// Whether nothing is configured (plain `ws://`, or `wss://` with public roots).
    pub fn is_empty(&self) -> bool {
        self.ca_file.is_none() && self.cert_file.is_none() && self.key_file.is_none()
    }

    /// Whether the settings can be used: a certificate without its key (or the reverse)
    /// is refused rather than half-applied.
    pub fn check(&self) -> Result<()> {
        match (&self.cert_file, &self.key_file) {
            (Some(_), Some(_)) | (None, None) => Ok(()),
            (Some(cert), None) => Err(Error::Tls {
                reason: format!(
                    "{} names a client certificate without its key_file",
                    cert.display()
                ),
            }),
            (None, Some(key)) => Err(Error::Tls {
                reason: format!("{} names a client key without its cert_file", key.display()),
            }),
        }
    }

    /// The rustls configuration this describes, reading the named files now.
    ///
    /// The crypto provider is named explicitly: this workspace links rustls with
    /// `aws_lc_rs`, and a process with more than one provider compiled in would panic on
    /// the default lookup.
    pub(crate) async fn client_config(&self) -> Result<rustls::ClientConfig> {
        self.check()?;
        let mut roots = rustls::RootCertStore::empty();
        match &self.ca_file {
            Some(path) => {
                for certificate in certificates(path).await? {
                    roots.add(certificate).map_err(|error| Error::Tls {
                        reason: format!("{}: {error}", path.display()),
                    })?;
                }
            }
            None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|error| Error::Tls {
                reason: format!("the tls versions: {error}"),
            })?
            .with_root_certificates(roots);
        Ok(match (&self.cert_file, &self.key_file) {
            (Some(cert), Some(key)) => builder
                .with_client_auth_cert(certificates(cert).await?, private_key(key).await?)
                .map_err(|error| Error::Tls {
                    reason: format!("the client certificate and key: {error}"),
                })?,
            _ => builder.with_no_client_auth(),
        })
    }
}

/// The certificates in a PEM file, in order.
async fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let bytes = tokio::fs::read(path).await.map_err(|error| Error::Io {
        path: path.display().to_string(),
        source: error,
    })?;
    let certificates: Vec<_> = rustls_pemfile::certs(&mut bytes.as_slice())
        .collect::<std::result::Result<_, _>>()
        .map_err(|error| Error::Tls {
            reason: format!("{}: {error}", path.display()),
        })?;
    if certificates.is_empty() {
        return Err(Error::Tls {
            reason: format!("{} holds no certificate", path.display()),
        });
    }
    Ok(certificates)
}

/// The first private key in a PEM file.
async fn private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let bytes = tokio::fs::read(path).await.map_err(|error| Error::Io {
        path: path.display().to_string(),
        source: error,
    })?;
    rustls_pemfile::private_key(&mut bytes.as_slice())
        .map_err(|error| Error::Tls {
            reason: format!("{}: {error}", path.display()),
        })?
        .ok_or_else(|| Error::Tls {
            reason: format!("{} holds no private key", path.display()),
        })
}
