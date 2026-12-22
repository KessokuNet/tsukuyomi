//! The wire over WebSocket, end to end: a real listener, the real client, and the same
//! frames. The mTLS test is the one that matters most: a tool host runs the caller's
//! commands, so a client certificate the CA did not sign (or none at all) must not get as
//! far as a greeting.

use std::path::PathBuf;
use std::time::Duration;

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
use tokio::net::TcpListener;
use tsukuyomi_core::ToolHost;
use tsukuyomi_toolhost::{ClientTls, Connection, Endpoint, Hello, SocketToolHost};
use tsukuyomi_toolserver::{Server, WebSocketTls};

const TIMEOUT: Duration = Duration::from_secs(30);

/// A server on a free loopback port, and the address it took.
async fn serve(
    tls: Option<tokio_rustls::TlsAcceptor>,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let address = listener.local_addr().expect("its address");
    let server = Server::new("test-host");
    let task = tokio::spawn(async move {
        let _ = server.serve_websocket(listener, tls).await;
    });
    (address, task)
}

#[tokio::test]
async fn a_websocket_greets_and_runs_a_tool() {
    let directory = tempfile::tempdir().expect("a scratch directory");
    std::fs::write(directory.path().join("notes.txt"), "over the websocket\n").expect("a file");
    let (address, server) = serve(None).await;

    let host = SocketToolHost::connect(
        Endpoint::websocket(format!("ws://{address}")),
        Hello {
            cwd: Some(directory.path().display().to_string()),
            bot: Some("kaguya".to_string()),
            ..Hello::default()
        },
    )
    .await
    .expect("the host greets over the websocket");
    let tools = host.definitions().await.expect("the catalog");
    assert!(
        tools.iter().any(|tool| tool.name == "read"),
        "the greeting carries the catalog: {tools:?}"
    );
    let text = host
        .execute("read", &serde_json::json!({"path": "notes.txt"}))
        .await
        .expect("a read over the websocket");
    // The read tool answers the text without the file's trailing newline, as it always has.
    assert_eq!(text, serde_json::json!("over the websocket"));

    server.abort();
}

/// One CA, and a server and client certificate it signed: the material a deployment has
/// on disk, generated here so no private key is committed.
struct Pki {
    ca: String,
    server_cert: String,
    server_key: String,
    client_cert: String,
    client_key: String,
}

fn pki() -> Pki {
    let ca_key = KeyPair::generate().expect("a CA key");
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).expect("CA parameters");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "tsukuyomi test CA");
    let ca = CertifiedIssuer::self_signed(ca_params, ca_key).expect("a CA");

    let server_key = KeyPair::generate().expect("a server key");
    let server_params =
        CertificateParams::new(vec!["127.0.0.1".to_string()]).expect("server parameters");
    let server_cert = server_params
        .signed_by(&server_key, &ca)
        .expect("a server certificate");

    let client_key = KeyPair::generate().expect("a client key");
    let client_params = CertificateParams::new(Vec::<String>::new()).expect("client parameters");
    let client_cert = client_params
        .signed_by(&client_key, &ca)
        .expect("a client certificate");

    Pki {
        ca: ca.pem(),
        server_cert: server_cert.pem(),
        server_key: server_key.serialize_pem(),
        client_cert: client_cert.pem(),
        client_key: client_key.serialize_pem(),
    }
}

#[tokio::test]
async fn mtls_refuses_a_client_without_a_certificate_and_greets_the_one_the_ca_signed() {
    let pki = pki();
    let directory = tempfile::tempdir().expect("a scratch directory");
    let write = |name: &str, contents: &str| {
        let path = directory.path().join(name);
        std::fs::write(&path, contents).expect("a pki file");
        path
    };
    let ca_file: PathBuf = write("ca.pem", &pki.ca);
    let server_cert = write("server.pem", &pki.server_cert);
    let server_key = write("server.key", &pki.server_key);
    let client_cert = write("client.pem", &pki.client_cert);
    let client_key = write("client.key", &pki.client_key);
    let acceptor = tsukuyomi_toolserver::tls::acceptor(&WebSocketTls {
        cert_file: server_cert,
        key_file: server_key,
        client_ca_file: ca_file.clone(),
    })
    .expect("an mTLS acceptor");
    let (address, server) = serve(Some(acceptor)).await;

    let endpoint = Endpoint::WebSocket {
        url: format!("wss://{address}"),
        tls: ClientTls {
            ca_file: Some(ca_file.clone()),
            cert_file: Some(client_cert),
            key_file: Some(client_key),
        },
    };
    let connection = tokio::time::timeout(TIMEOUT, Connection::connect(endpoint, Hello::default()))
        .await
        .expect("the handshake finishes")
        .expect("the mTLS client is greeted");
    assert_eq!(connection.welcome().host_name.as_deref(), Some("test-host"));
    drop(connection);

    // Trusting the server is not enough: without a client certificate the handshake is
    // refused before any frame crosses.
    let endpoint = Endpoint::WebSocket {
        url: format!("wss://{address}"),
        tls: ClientTls {
            ca_file: Some(ca_file),
            ..ClientTls::default()
        },
    };
    match tokio::time::timeout(TIMEOUT, Connection::connect(endpoint, Hello::default())).await {
        Ok(Err(_)) => {}
        Ok(Ok(_)) => panic!("a client without a certificate is refused"),
        Err(_) => panic!("the handshake finishes, refused or not"),
    }

    server.abort();
}
