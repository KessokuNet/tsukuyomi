//! The client's WebSocket rules, proved without a server.

use tsukuyomi_toolhost::{Connection, Endpoint, Hello};

/// The wire runs shell commands on the other machine, so plaintext is only ever this
/// machine: a `ws://` endpoint off loopback is refused before it connects anywhere.
#[tokio::test]
async fn plaintext_off_loopback_is_refused_before_connecting() {
    let error =
        match Connection::connect(Endpoint::websocket("ws://192.0.2.1:7430"), Hello::default())
            .await
        {
            Ok(_) => panic!("a plaintext tool wire off loopback must be refused"),
            Err(error) => error,
        };
    assert!(error.to_string().contains("not loopback"), "{error}");
}
