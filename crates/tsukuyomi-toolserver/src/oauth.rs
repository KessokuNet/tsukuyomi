//! OAuth for HTTP MCP servers: the `[mcp.oauth]` table's two grants, and the
//! login that authorizes the interactive one.
//!
//! rmcp's authorization manager owns discovery, the token exchanges and the
//! refresh-token grant; this module owns what the config and the host add:
//! where the issued tokens live on disk ([`FileCredentialStore`], mode 0600),
//! the client secret the stored client is re-configured with (a stored client
//! id alone cannot refresh a confidential client), the re-exchange a
//! client-credentials token needs when the server rejects it (those tokens
//! carry no refresh token, so rmcp can only answer `AuthRequired` —
//! [`RenewingClient`] turns that into a fresh exchange and one retry), and
//! the one-time browser login behind `tsk mcp auth` (the toolserver binary's own
//! `mcp login` alias does the same, for hosts that deploy only that binary).
//!
//! ```toml
//! # authorization_code: log in once, tokens at rest in credentials_file,
//! # refreshed by the daemon from there.
//! [[mcp]]
//! name = "remote"
//! url = "https://mcp.example.com/mcp"
//!
//! [mcp.oauth]
//! grant = "authorization_code"
//! credentials_file = "remote.credentials.json"
//!
//! # client_credentials: a pre-registered client, no browser, re-exchanged
//! # on expiry or rejection.
//! [[mcp]]
//! name = "service"
//! url = "https://mcp.example.com/mcp"
//!
//! [mcp.oauth]
//! grant = "client_credentials"
//! client_id = "my-client"
//! client_secret_env = "SERVICE_CLIENT_SECRET"
//! scopes = ["mcp"]
//! ```
//!
//! No token value is ever logged from here: errors name the server and the
//! setting, and [`McpServerConfig::configured_secrets`](crate::config::McpServerConfig::configured_secrets)
//! feeds the stored tokens and the client secret to the masker.

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::stream::BoxStream;
use http::{HeaderName, HeaderValue};
use rmcp::model::ClientJsonRpcMessage;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::auth::{
    AuthClient, AuthError, AuthorizationManager, AuthorizationRequest, AuthorizationSession,
    ClientCredentialsConfig, CredentialStore, OAuthClientConfig, StoredCredentials,
};
use rmcp::transport::streamable_http_client::{
    SseError, StreamableHttpClient, StreamableHttpClientTransportConfig, StreamableHttpError,
    StreamableHttpPostResponse, StreamableHttpResponseLimits,
};
use sse_stream::Sse;
use stable_eyre::eyre::{bail, eyre};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::config::{McpServerConfig, OAuthGrant};

/// The HTTP client rmcp's auth client wraps. rmcp 3.12 is built on reqwest
/// 0.13 while this workspace's own reqwest is 0.12 (`tools/read.rs`): the
/// two `Client` types are distinct, and only rmcp's implements the trait
/// `AuthClient` requires.
type McpHttpClient = rmcp_reqwest::Client;
type McpHttpError = rmcp_reqwest::Error;

/// rmcp's credential store on one file: the issued tokens as JSON, replaced
/// atomically and readable only by their owner.
///
/// A missing file is `Ok(None)` (not authorized yet, which the transports
/// turn into a login instruction); an unreadable or unparseable one is a
/// store error naming the path — never its contents.
pub struct FileCredentialStore {
    path: PathBuf,
}

impl FileCredentialStore {
    /// Store credentials at `path` (the config's `credentials_file`).
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// The file the credentials live in.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn store_error(path: &Path, what: &str, source: &(dyn std::error::Error + 'static)) -> AuthError {
    AuthError::CredentialStoreError(format!("{what} at {}: {source}", path.display()))
}

#[async_trait::async_trait]
impl CredentialStore for FileCredentialStore {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let text = match std::fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(store_error(&self.path, "reading oauth credentials", &error)),
        };
        if text.trim().is_empty() {
            return Ok(None);
        }
        serde_json::from_str(&text)
            .map(Some)
            .map_err(|error| store_error(&self.path, "parsing oauth credentials", &error))
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        let text = serde_json::to_string(&credentials)
            .map_err(|error| store_error(&self.path, "serializing oauth credentials", &error))?;
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|error| {
                store_error(
                    &self.path,
                    "creating the oauth credentials directory",
                    &error,
                )
            })?;
        }
        // Write beside the target, then rename over it: a crash mid-write
        // leaves the previous credentials standing, never a torn file.
        let temp = temp_sibling(&self.path)?;
        let result = write_private(&temp, &text).and_then(|()| {
            std::fs::rename(&temp, &self.path)
                .map_err(|error| store_error(&self.path, "storing oauth credentials", &error))
        });
        if result.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        result
    }

    async fn clear(&self) -> Result<(), AuthError> {
        match std::fs::remove_file(&self.path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(store_error(
                &self.path,
                "clearing oauth credentials",
                &error,
            )),
        }
    }
}

/// A writable sibling of `path` to stage a save on, named for this process.
fn temp_sibling(path: &Path) -> Result<PathBuf, AuthError> {
    let mut name = path
        .file_name()
        .ok_or_else(|| {
            AuthError::CredentialStoreError(format!(
                "oauth credentials path {} has no file name",
                path.display()
            ))
        })?
        .to_owned();
    name.push(format!(".tmp{}", std::process::id()));
    Ok(match path.parent() {
        Some(parent) => parent.join(name),
        None => PathBuf::from(name),
    })
}

/// Write `text` to a fresh `path`, owner-only (mode 0600) where the platform
/// says so.
fn write_private(path: &Path, text: &str) -> Result<(), AuthError> {
    use std::io::Write;

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(path)
        .map_err(|error| store_error(path, "writing oauth credentials", &error))?;
    file.write_all(text.as_bytes())
        .map_err(|error| store_error(path, "writing oauth credentials", &error))?;
    #[cfg(unix)]
    {
        // A staged file that already existed keeps its old mode through
        // creation; tighten it before the rename makes it the store.
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

/// An authorization manager for `url`, with the server's file credential
/// store plugged in when its oauth settings name a credentials file.
async fn manager_for(
    server: &McpServerConfig,
    url: &str,
) -> stable_eyre::Result<AuthorizationManager> {
    let mut manager = AuthorizationManager::new(url).await.map_err(|error| {
        eyre!(
            "mcp server {}: oauth setup for {url} failed: {error}",
            server.name
        )
    })?;
    if let Some(path) = server
        .oauth
        .as_ref()
        .and_then(|oauth| oauth.credentials_file.as_ref())
    {
        manager.set_credential_store(FileCredentialStore::new(path.clone()));
    }
    Ok(manager)
}

/// The streamable-HTTP transport for an `authorization_code` server: the
/// stored credentials (refreshed by rmcp through the refresh-token grant),
/// with the configured client secret put back on the stored client.
///
/// [`AuthorizationManager::initialize_from_store`] configures only the
/// stored client id, secretless — a confidential client cannot refresh
/// that way, so when the config names a secret the client is re-configured
/// with it; a configured `client_id` that is not the stored one is refused
/// outright, since its tokens were issued to a different client.
pub async fn authorization_code_transport(
    server: &McpServerConfig,
    url: &str,
) -> stable_eyre::Result<StreamableHttpClientTransport<AuthClient<McpHttpClient>>> {
    let oauth = server
        .oauth
        .as_ref()
        .ok_or_else(|| eyre!("mcp server {} names no oauth settings", server.name))?;
    let mut manager = manager_for(server, url).await?;
    if !manager.initialize_from_store().await.map_err(|error| {
        eyre!(
            "mcp server {}: oauth credentials could not be loaded: {error}",
            server.name
        )
    })? {
        bail!(
            "mcp server {} is not authorized; run `tsk mcp auth {}` on this host (or this binary's `mcp login {}`) to authorize it",
            server.name,
            server.name,
            server.name
        );
    }
    if let Some(configured_id) = &oauth.client_id {
        let (stored_id, _) = manager.get_credentials().await.map_err(|error| {
            eyre!(
                "mcp server {}: oauth credentials could not be read: {error}",
                server.name
            )
        })?;
        if &stored_id != configured_id {
            bail!(
                "mcp server {} is configured for oauth client {configured_id} but its stored credentials belong to a different client; \
                 run `tsk mcp auth {}` on this host (or this binary's `mcp login {}`) to authorize it again",
                server.name,
                server.name,
                server.name
            );
        }
    }
    if let Some(secret) = server.oauth_client_secret()? {
        let (stored_id, _) = manager.get_credentials().await.map_err(|error| {
            eyre!(
                "mcp server {}: oauth credentials could not be read: {error}",
                server.name
            )
        })?;
        let redirect_uri = oauth
            .redirect_uri
            .clone()
            .unwrap_or_else(|| url.to_string());
        manager
            .configure_client(
                OAuthClientConfig::new(stored_id, redirect_uri).with_client_secret(secret),
            )
            .map_err(|error| {
                eyre!(
                    "mcp server {}: oauth client could not be configured: {error}",
                    server.name
                )
            })?;
    }
    let client = AuthClient::new(McpHttpClient::new(), manager);
    Ok(StreamableHttpClientTransport::with_client(
        client,
        StreamableHttpClientTransportConfig::with_uri(url.to_string()),
    ))
}

/// The streamable-HTTP transport for a `client_credentials` server: discover,
/// validate, configure and exchange once here, then let [`RenewingClient`]
/// re-exchange whenever the server rejects the current token.
pub async fn client_credentials_transport(
    server: &McpServerConfig,
    url: &str,
) -> stable_eyre::Result<StreamableHttpClientTransport<RenewingClient>> {
    let oauth = server
        .oauth
        .as_ref()
        .ok_or_else(|| eyre!("mcp server {} names no oauth settings", server.name))?;
    let client_id = oauth.client_id.clone().ok_or_else(|| {
        eyre!(
            "mcp server {} uses oauth client_credentials without a client_id",
            server.name
        )
    })?;
    let client_secret = server.oauth_client_secret()?.ok_or_else(|| {
        eyre!(
            "mcp server {} uses oauth client_credentials without a client secret",
            server.name
        )
    })?;
    let mut manager = manager_for(server, url).await?;
    let resolution = manager.resolve_metadata().await.map_err(|error| {
        eyre!(
            "mcp server {}: oauth discovery failed: {error}",
            server.name
        )
    })?;
    manager.set_metadata(resolution.metadata);
    let config = ClientCredentialsConfig::ClientSecret {
        client_id,
        client_secret,
        scopes: oauth.scopes.clone(),
        resource: Some(url.to_string()),
    };
    manager
        .validate_client_credentials_metadata(&config)
        .map_err(|error| {
            eyre!("mcp server {}: oauth client_credentials is not supported by its authorization server: {error}", server.name)
        })?;
    manager
        .configure_client_credentials(&config)
        .map_err(|error| {
            eyre!(
                "mcp server {}: oauth client could not be configured: {error}",
                server.name
            )
        })?;
    manager
        .exchange_client_credentials(&config)
        .await
        .map_err(|error| {
            eyre!(
                "mcp server {}: oauth client_credentials exchange failed: {error}",
                server.name
            )
        })?;
    let inner = AuthClient::new(McpHttpClient::new(), manager);
    let renewing = RenewingClient {
        manager: Arc::clone(&inner.auth_manager),
        inner,
        config,
    };
    Ok(StreamableHttpClientTransport::with_client(
        renewing,
        StreamableHttpClientTransportConfig::with_uri(url.to_string()),
    ))
}

/// An [`AuthClient`] that renews a client-credentials token itself.
///
/// Client-credentials tokens have no refresh token, so when one expires or
/// is rejected rmcp can only surface its auth-required challenge. This
/// wrapper exchanges the client credentials again and retries the call
/// once, so a long-lived host needs no reconnect when a token lapses.
#[derive(Clone)]
pub struct RenewingClient {
    inner: AuthClient<McpHttpClient>,
    manager: Arc<tokio::sync::Mutex<AuthorizationManager>>,
    config: ClientCredentialsConfig,
}

/// Whether an error is rmcp asking for (re)authorization: for a
/// client-credentials token that means exchange again, not log in.
fn auth_required(error: &StreamableHttpError<McpHttpError>) -> bool {
    matches!(
        error,
        StreamableHttpError::AuthRequired(_)
            | StreamableHttpError::Auth(AuthError::AuthorizationRequired)
    )
}

impl RenewingClient {
    /// Exchange the client credentials for a fresh token, stored through the
    /// shared manager (and the file store behind it, when one is configured).
    async fn renew(&self) -> Result<(), StreamableHttpError<McpHttpError>> {
        let manager = self.manager.lock().await;
        manager
            .exchange_client_credentials(&self.config)
            .await
            .map_err(StreamableHttpError::Auth)?;
        Ok(())
    }
}

impl StreamableHttpClient for RenewingClient {
    type Error = McpHttpError;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        match self
            .inner
            .post_message(
                Arc::clone(&uri),
                message.clone(),
                session_id.clone(),
                auth_header.clone(),
                custom_headers.clone(),
            )
            .await
        {
            Err(error) if auth_required(&error) => {
                self.renew().await?;
                self.inner
                    .post_message(uri, message, session_id, auth_header, custom_headers)
                    .await
            }
            result => result,
        }
    }

    async fn post_message_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        match self
            .inner
            .post_message_with_max_sse_event_size(
                Arc::clone(&uri),
                message.clone(),
                session_id.clone(),
                auth_header.clone(),
                custom_headers.clone(),
                max_sse_event_size,
            )
            .await
        {
            Err(error) if auth_required(&error) => {
                self.renew().await?;
                self.inner
                    .post_message_with_max_sse_event_size(
                        uri,
                        message,
                        session_id,
                        auth_header,
                        custom_headers,
                        max_sse_event_size,
                    )
                    .await
            }
            result => result,
        }
    }

    async fn post_message_with_response_limits(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        limits: StreamableHttpResponseLimits,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        match self
            .inner
            .post_message_with_response_limits(
                Arc::clone(&uri),
                message.clone(),
                session_id.clone(),
                auth_header.clone(),
                custom_headers.clone(),
                limits,
            )
            .await
        {
            Err(error) if auth_required(&error) => {
                self.renew().await?;
                self.inner
                    .post_message_with_response_limits(
                        uri,
                        message,
                        session_id,
                        auth_header,
                        custom_headers,
                        limits,
                    )
                    .await
            }
            result => result,
        }
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<Self::Error>> {
        match self
            .inner
            .delete_session(
                Arc::clone(&uri),
                Arc::clone(&session_id),
                auth_header.clone(),
                custom_headers.clone(),
            )
            .await
        {
            Err(error) if auth_required(&error) => {
                self.renew().await?;
                self.inner
                    .delete_session(uri, session_id, auth_header, custom_headers)
                    .await
            }
            result => result,
        }
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<BoxStream<'static, Result<Sse, SseError>>, StreamableHttpError<Self::Error>> {
        match self
            .inner
            .get_stream(
                Arc::clone(&uri),
                session_id.clone(),
                last_event_id.clone(),
                auth_header.clone(),
                custom_headers.clone(),
            )
            .await
        {
            Err(error) if auth_required(&error) => {
                self.renew().await?;
                self.inner
                    .get_stream(uri, session_id, last_event_id, auth_header, custom_headers)
                    .await
            }
            result => result,
        }
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> Result<BoxStream<'static, Result<Sse, SseError>>, StreamableHttpError<Self::Error>> {
        match self
            .inner
            .get_stream_with_max_sse_event_size(
                Arc::clone(&uri),
                session_id.clone(),
                last_event_id.clone(),
                auth_header.clone(),
                custom_headers.clone(),
                max_sse_event_size,
            )
            .await
        {
            Err(error) if auth_required(&error) => {
                self.renew().await?;
                self.inner
                    .get_stream_with_max_sse_event_size(
                        uri,
                        session_id,
                        last_event_id,
                        auth_header,
                        custom_headers,
                        max_sse_event_size,
                    )
                    .await
            }
            result => result,
        }
    }
}

/// A login in progress: where to send the browser, where it comes back to,
/// and the session that exchanges the returned code. Holds the loopback
/// listener when login is listening for the redirect itself.
pub struct LoginSession {
    /// The authorization-server URL to open in a browser.
    pub auth_url: String,
    /// The redirect URI the browser returns to after authorizing.
    pub redirect_uri: String,
    /// The loopback listener awaiting the redirect, when login listens.
    pub listener: Option<TcpListener>,
    /// The rmcp session (PKCE verifier and state ride inside its manager).
    pub session: AuthorizationSession,
    /// The server being authorized, for messages.
    pub server_name: String,
    /// Where the exchanged credentials will have been saved.
    pub credentials_file: PathBuf,
}

/// Start a login for one `authorization_code` server: discover its
/// authorization server, settle the redirect URI (the config's, or a free
/// loopback port login listens on), and build the authorization URL —
/// pre-registered client when the config names one, dynamic registration
/// otherwise. Nothing is exchanged yet; [`finish_login`] completes it.
pub async fn begin_login(server: &McpServerConfig) -> stable_eyre::Result<LoginSession> {
    server.validate_oauth()?;
    let oauth = server.oauth.as_ref().ok_or_else(|| {
        eyre!(
            "mcp server {} names no oauth settings; login needs oauth authorization_code settings",
            server.name
        )
    })?;
    if oauth.grant != OAuthGrant::AuthorizationCode {
        bail!(
            "mcp server {} oauth grant is not authorization_code; only authorization_code can be logged in interactively",
            server.name
        );
    }
    let url = server.url.clone().ok_or_else(|| {
        eyre!(
            "mcp server {} names no url; login is for a url server",
            server.name
        )
    })?;
    let credentials_file = oauth.credentials_file.clone().ok_or_else(|| {
        eyre!(
            "mcp server {} uses oauth authorization_code without a credentials_file",
            server.name
        )
    })?;

    let (redirect_uri, listener) = match &oauth.redirect_uri {
        Some(uri) => {
            let parsed = url::Url::parse(uri).map_err(|error| {
                eyre!(
                    "mcp server {} oauth redirect_uri {uri} is not a valid URL: {error}",
                    server.name
                )
            })?;
            match loopback_listen_address(&parsed) {
                Some(address) => {
                    let shown = std::net::SocketAddr::from(address);
                    let listener = TcpListener::bind(address).await.map_err(|error| {
                        eyre!(
                            "mcp server {} could not listen on {shown} for the oauth redirect: {error}",
                            server.name
                        )
                    })?;
                    (uri.clone(), Some(listener))
                }
                None => (uri.clone(), None),
            }
        }
        None => {
            let listener = TcpListener::bind("127.0.0.1:0").await.map_err(|error| {
                eyre!(
                    "mcp server {} could not listen on loopback for the oauth redirect: {error}",
                    server.name
                )
            })?;
            let port = listener.local_addr()?.port();
            (format!("http://127.0.0.1:{port}/callback"), Some(listener))
        }
    };

    let mut manager = AuthorizationManager::new(url.as_str())
        .await
        .map_err(|error| eyre!("mcp server {}: oauth setup failed: {error}", server.name))?;
    manager.set_credential_store(FileCredentialStore::new(credentials_file.clone()));
    let resolution = manager.resolve_metadata().await.map_err(|error| {
        eyre!(
            "mcp server {}: oauth discovery failed: {error}",
            server.name
        )
    })?;
    manager.set_metadata(resolution.metadata);

    let mut request =
        AuthorizationRequest::new(redirect_uri.clone()).with_client_name("tsukuyomi-toolserver");
    if let Some(client_id) = &oauth.client_id {
        request = request.with_preregistered_client(client_id.clone());
    }
    if let Some(secret) = server.oauth_client_secret()? {
        request = request.with_client_secret(secret);
    }
    if !oauth.scopes.is_empty() {
        request = request.with_scopes(oauth.scopes.iter().map(String::as_str));
    }
    let session = AuthorizationSession::new(manager, request)
        .await
        .map_err(|(_, error)| {
            eyre!(
                "mcp server {}: oauth login could not start: {error}",
                server.name
            )
        })?;
    let auth_url = session.auth_url.clone();
    Ok(LoginSession {
        auth_url,
        redirect_uri,
        listener,
        session,
        server_name: server.name.clone(),
        credentials_file,
    })
}

/// The listen address a configured redirect URI asks login to listen on:
/// a loopback host with an explicit port, anywhere else (or a loopback URI
/// on the default port, which login cannot bind) is paste-only.
fn loopback_listen_address(redirect: &url::Url) -> Option<(IpAddr, u16)> {
    let ip = match redirect.host()? {
        url::Host::Ipv4(ip) if ip.is_loopback() => IpAddr::V4(ip),
        url::Host::Ipv6(ip) if ip.is_loopback() => IpAddr::V6(ip),
        url::Host::Domain(domain) if domain.eq_ignore_ascii_case("localhost") => {
            IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        }
        _ => return None,
    };
    // Only an explicit port is listened on; the default port of a
    // port-less loopback URI is not login's to bind.
    Some((ip, redirect.port()?))
}

/// Complete a login with the callback URL the browser was redirected to:
/// exchange the code (saving the credentials through the file store) and
/// say where they were saved. No token value is printed; a token response
/// with no refresh token earns a warning that a fresh login will be needed
/// once it expires.
pub async fn finish_login(session: LoginSession, callback_url: &str) -> stable_eyre::Result<()> {
    let token = session
        .session
        .handle_callback_url(callback_url)
        .await
        .map_err(|error| {
            eyre!(
                "mcp server {}: oauth login failed: {error}",
                session.server_name
            )
        })?;
    eprintln!(
        "mcp server {}: authorized; credentials saved to {}",
        session.server_name,
        session.credentials_file.display()
    );
    let has_refresh_token = serde_json::to_value(&token)
        .ok()
        .and_then(|value| value.get("refresh_token").cloned())
        .and_then(|value| value.as_str().map(str::to_string))
        .is_some_and(|refresh| !refresh.is_empty());
    if !has_refresh_token {
        eprintln!(
            "mcp server {}: warning: the authorization server issued no refresh token; \
             the daemon will need a fresh login after this token expires",
            session.server_name
        );
    }
    Ok(())
}

/// Run a whole login: begin, send the person to the authorization URL (and
/// try `xdg-open` for them), then wait — on the loopback listener when
/// there is one, racing a pasted callback URL so a redirect to a domain
/// the browser cannot reach still completes — and finish. Five minutes,
/// then a clear refusal.
pub async fn login(server: &McpServerConfig) -> stable_eyre::Result<()> {
    let mut session = begin_login(server).await?;
    eprintln!(
        "mcp server {}: open this URL in your browser to authorize it:\n{}",
        session.server_name, session.auth_url
    );
    let _ = std::process::Command::new("xdg-open")
        .arg(&session.auth_url)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
    let redirect_uri = session.redirect_uri.clone();
    let listener = session.listener.take();
    let callback_url = tokio::time::timeout(
        Duration::from_secs(300),
        wait_for_callback(server, listener, &redirect_uri),
    )
    .await
    .map_err(|_| {
        eyre!(
            "mcp server {} oauth login timed out after 5 minutes waiting for the authorization callback; run login again to retry",
            server.name
        )
    })??;
    finish_login(session, &callback_url).await
}

/// Wait for the callback: on the loopback listener (racing pasted input)
/// when login is listening, by pasting alone when it is not.
async fn wait_for_callback(
    server: &McpServerConfig,
    listener: Option<TcpListener>,
    redirect_uri: &str,
) -> stable_eyre::Result<String> {
    match listener {
        Some(listener) => wait_on_listener(server, listener, redirect_uri).await,
        None => wait_for_paste(server).await,
    }
}

/// Race the browser's redirect against a pasted callback URL until one
/// arrives; stdin closing leaves the listener to wait on alone.
async fn wait_on_listener(
    server: &McpServerConfig,
    listener: TcpListener,
    redirect_uri: &str,
) -> stable_eyre::Result<String> {
    eprintln!(
        "mcp server {}: waiting for the browser to return to {redirect_uri} (or paste the callback URL here and press Enter)",
        server.name
    );
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted.map_err(|error| {
                    eyre!("mcp server {} could not accept the oauth redirect: {error}", server.name)
                })?;
                return respond_to_callback(server, stream, redirect_uri).await;
            }
            line = lines.next_line() => {
                match line {
                    Ok(Some(line)) if !line.trim().is_empty() => {
                        return Ok(line.trim().to_string());
                    }
                    Ok(Some(_)) => {}
                    // Stdin closed (or unreadable): the listener is all that is left.
                    Ok(None) | Err(_) => break,
                }
            }
        }
    }
    let (stream, _) = listener.accept().await.map_err(|error| {
        eyre!(
            "mcp server {} could not accept the oauth redirect: {error}",
            server.name
        )
    })?;
    respond_to_callback(server, stream, redirect_uri).await
}

/// The paste-only wait: the redirect URI was not login's to listen on, so
/// the person pastes the full callback URL the browser landed on.
async fn wait_for_paste(server: &McpServerConfig) -> stable_eyre::Result<String> {
    eprintln!(
        "mcp server {}: paste the full callback URL here and press Enter:",
        server.name
    );
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        match lines.next_line().await {
            Ok(Some(line)) if !line.trim().is_empty() => return Ok(line.trim().to_string()),
            Ok(Some(_)) => {}
            Ok(None) => bail!(
                "mcp server {} oauth login: stdin closed before a callback URL was pasted; run login again",
                server.name
            ),
            Err(error) => bail!(
                "mcp server {} oauth login could not read the pasted callback URL: {error}",
                server.name
            ),
        }
    }
}

/// Answer one browser redirect on the loopback listener: say so in the
/// browser, and rebuild the callback URL from the redirect origin and the
/// request target (any path is accepted — the query carries the code).
async fn respond_to_callback(
    server: &McpServerConfig,
    mut stream: TcpStream,
    redirect_uri: &str,
) -> stable_eyre::Result<String> {
    let target = read_request_target(server, &mut stream).await?;
    let body = "authorization received, return to the terminal";
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
    if target.starts_with("http://") || target.starts_with("https://") {
        return Ok(target);
    }
    let origin = url::Url::parse(redirect_uri).map_err(|error| {
        eyre!(
            "mcp server {} oauth redirect_uri is not a valid URL: {error}",
            server.name
        )
    })?;
    Ok(format!("{}{target}", origin.origin().ascii_serialization()))
}

/// Read one HTTP request's target from a loopback connection, up to the end
/// of its headers.
async fn read_request_target(
    server: &McpServerConfig,
    stream: &mut TcpStream,
) -> stable_eyre::Result<String> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        if buffer.windows(4).any(|window| window == b"\r\n\r\n") || buffer.len() >= 16_384 {
            break;
        }
        match stream.read(&mut chunk).await {
            Ok(0) => break,
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
            Err(error) => {
                bail!(
                    "mcp server {} could not read the oauth redirect: {error}",
                    server.name
                );
            }
        }
    }
    let head = String::from_utf8_lossy(&buffer);
    let first_line = head.lines().next().unwrap_or_default();
    let mut parts = first_line.split_whitespace();
    let _method = parts.next();
    parts.next().map(str::to_string).ok_or_else(|| {
        eyre!(
            "mcp server {} oauth redirect was not an HTTP request",
            server.name
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The file store round-trips what rmcp writes, owner-only, and clears.
    #[tokio::test]
    async fn file_credentials_roundtrip_owner_only_and_clear() {
        let directory = tempfile::tempdir().expect("a scratch directory");
        let path = directory.path().join("nested/deep/credentials.json");
        let store = FileCredentialStore::new(path.clone());

        // A missing file is "not authorized yet", not an error.
        assert!(store.load().await.expect("a missing load").is_none());

        let token_response: rmcp::transport::auth::OAuthTokenResponse =
            serde_json::from_value(serde_json::json!({
                "access_token": "test-access",
                "refresh_token": "test-refresh",
                "token_type": "Bearer",
                "expires_in": 3600,
            }))
            .expect("a token response");
        let credentials = StoredCredentials::new(
            "test-client".to_string(),
            Some(token_response),
            vec!["mcp".to_string()],
            Some(42),
        )
        .with_issuer(Some("http://127.0.0.1:9".to_string()));
        store.save(credentials).await.expect("a save");

        let loaded = store.load().await.expect("a load").expect("stored");
        assert_eq!(loaded.client_id, "test-client");
        assert_eq!(loaded.granted_scopes, ["mcp"]);
        assert_eq!(loaded.token_received_at, Some(42));
        assert_eq!(loaded.issuer.as_deref(), Some("http://127.0.0.1:9"));
        let token =
            serde_json::to_value(loaded.token_response.expect("a token")).expect("a token value");
        assert_eq!(token["access_token"], "test-access");
        assert_eq!(token["refresh_token"], "test-refresh");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("the file")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "credentials are owner-only: {mode:o}");
        }

        store.clear().await.expect("a clear");
        assert!(!path.exists());
        assert!(store.load().await.expect("a load after clear").is_none());
        store.clear().await.expect("clearing a missing file");
    }
}
