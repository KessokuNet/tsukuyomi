//! Secret masking: what no tool output may carry back to the model.
//!
//! A tool result is replayed into the model's context and written to the transcript, so a
//! credential that a command prints, a file that `read` opens, or an MCP server that answers
//! with one becomes a leak the moment it crosses the wire. This module is the one place that
//! decides what may cross, porting pots' two layers (`src/core/secrets.ts` there):
//!
//! * **known values**, matched exactly: the values of secret-named variables this process
//!   knows — its own environment, the shell environment a client greets with, MCP servers'
//!   configured `env` in this host's config file, and the socket token. Only the names are
//!   ever inspected to collect them; a value is held in memory here and never logged (the
//!   `Debug` impl prints a count, not a value).
//! * **shapes**, for a value nobody configured: provider and forge keys (`sk-…`, `ghp_…`,
//!   `github_pat_…`), Slack and Discord bot tokens, AWS and Google keys, JWTs, PEM blocks,
//!   `Authorization`/`Bearer`/`Cookie` headers, credentials embedded in URLs, assignments
//!   whose key names a secret (`api_key=…`, `"password": "…"`), and the long varied run or
//!   64-hex run pots masks as a token-taking size.
//!
//! Every masked value becomes [`MASK`], so the model can see that something was there and
//! that it is gone. Masking is conservative about ordinary output: a value under
//! [`MIN_SECRET_LENGTH`] characters is left alone, keys that name a thing rather than unlock
//! it (`*_PATH`, `*_NAME`, `*_ID`, `TOKEN_URL`, … — pots' naming keys) are not treated as
//! secret assignments, and an unquoted assignment value that looks like an ordinary
//! identifier (letters only, under 16 characters, no digit or symbol) is left alone too, so
//! code such as `password = hashPassword(…)` survives a read.
//!
//! # Where it is applied
//!
//! Two choke points, both in this crate, because there are two ways tool output leaves:
//!
//! * `Server::run_call` (`server.rs`) masks the `result` frame's value, the error message of
//!   a failed call, and the streamed `output` events of `bash` and the environment `exec`
//!   (through [`MaskedStream`], which holds back a tail that could be the start of a secret
//!   split across chunks). This is the wire every tool result crosses, built-ins, MCP and
//!   the environment surface alike.
//! * `Registry::call` (`tools/mod.rs`) masks what a tool answers its caller, so a
//!   `python_codemode` script is handed masked results too and cannot re-encode a raw
//!   secret into its own result. The server mask is on top of this one, with the wider set
//!   of known values (config file, socket token); masking is idempotent, so the overlap
//!   costs nothing.
//!
//! Deliberately not masked: the catalog (`welcome`, `tool.list` definitions are masked as a
//! result value at the server, but tool names and schemas are structure, not output),
//! paths and spill paths (locators this host generated, which the caller must still be able
//! to follow), image `data` (pots' rule: image bytes are not text), the environment surface's
//! binary reads (`readBinaryFile`, `readHandleBytes` return base64 bytes for a runtime, not
//! text for a model — masking them would corrupt the transfer), and a watch event's paths.
//! A spill file still holds the complete unmasked output on this host, as pots' does; a
//! model that reads it back through `read` gets the masked text.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

/// What a masked secret becomes in tool output.
pub const MASK: &str = "[secret]";

/// Shorter values are not masked: they come up in other text by chance.
pub const MIN_SECRET_LENGTH: usize = 8;

/// How much of a streamed tail is held back at most, pots' `HOLD_CHARS`: more than any token
/// shape needs, short enough that a line still reaches the client while it is written.
const HOLD_CHARS: usize = 512;

/// The values this masker knows exactly, longest first so an overlap masks the longer value.
///
/// The values are secrets, so this type prints only how many it holds.
#[derive(Clone, PartialEq, Eq)]
pub struct Masker {
    values: Vec<String>,
}

impl std::fmt::Debug for Masker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Masker")
            .field("known_secrets", &self.values.len())
            .finish()
    }
}

impl Masker {
    /// A masker that knows no values: shapes only.
    pub fn new() -> Self {
        Self { values: Vec::new() }
    }

    /// A masker knowing `values`, filtered the way pots filters a secret file's: at least
    /// [`MIN_SECRET_LENGTH`] characters and at least four distinct characters, so a common
    /// short string is never masked everywhere it happens to appear.
    pub fn with_values(values: impl IntoIterator<Item = String>) -> Self {
        let mut masker = Self::new();
        masker.add(values);
        masker
    }

    /// The masker for a set of `NAME=value` pairs (a process environment, a client's shell
    /// environment, an MCP server's configured env): the values of the pairs whose name
    /// is secret-shaped and does not merely name a thing, as pots reads a secrets file.
    pub fn from_env_pairs(pairs: impl IntoIterator<Item = (String, String)>) -> Self {
        Self::with_values(values_from_env_pairs(pairs))
    }

    /// Add more known values, keeping the longest-first order.
    pub fn add(&mut self, values: impl IntoIterator<Item = String>) {
        let mut all: BTreeSet<String> = self.values.iter().cloned().collect();
        for value in values {
            let value = value.trim().trim_matches(|c| c == '"' || c == '\'');
            if qualifies(value) {
                all.insert(value.to_string());
            }
        }
        self.values = all.into_iter().collect();
        self.values
            .sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    }

    /// This masker plus `extra`'s values: a server's configured secrets over a session's.
    pub fn merged(&self, extra: &Masker) -> Masker {
        let mut masker = self.clone();
        masker.add(extra.values.iter().cloned());
        masker
    }

    /// Whether no known value is held.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// `text` with every known secret and every secret-shaped value replaced by [`MASK`].
    pub fn mask(&self, text: &str) -> String {
        if text.len() < MIN_SECRET_LENGTH {
            return text.to_string();
        }
        let mut masked = text.to_string();
        for value in &self.values {
            if masked.contains(value.as_str()) {
                masked = masked.replace(value.as_str(), MASK);
            }
        }
        mask_shapes(&masked)
    }

    /// Any JSON-like value with its strings masked, keys left alone: they are the shape of
    /// the value, not its content. An image's `data` is left alone, as pots leaves it:
    /// image bytes are not text, and a base64 image would not survive masking.
    pub fn mask_value(&self, value: &Value) -> Value {
        match value {
            Value::String(text) => Value::String(self.mask(text)),
            Value::Array(items) => {
                Value::Array(items.iter().map(|item| self.mask_value(item)).collect())
            }
            Value::Object(map) => {
                let is_image = map.get("type").and_then(Value::as_str) == Some("image");
                Value::Object(
                    map.iter()
                        .map(|(key, item)| {
                            let item = if is_image && key == "data" {
                                item.clone()
                            } else {
                                self.mask_value(item)
                            };
                            (key.clone(), item)
                        })
                        .collect(),
                )
            }
            other => other.clone(),
        }
    }

    /// A masked stream over this masker's secrets: a secret split between two chunks is
    /// masked too, because the tail that could be its start waits for the next chunk.
    pub fn stream(&self) -> MaskedStream<'_> {
        MaskedStream {
            masker: self,
            held: String::new(),
        }
    }
}

impl Default for Masker {
    fn default() -> Self {
        Self::new()
    }
}

/// Text with every token-shaped value replaced by [`MASK`] and nothing else: the shape layer
/// alone, pots' `maskTokens`. A git SHA, an id of one case, or a long ordinary name comes
/// up in every log and is left readable.
pub fn mask_tokens(text: &str) -> String {
    Masker::new().mask(text)
}

/// The known-secret values of `NAME=value` pairs: the value of each pair whose name is
/// secret-shaped, except names that describe a thing (`BANK_ACCOUNT_NAME`, `BW_CLIENTID`,
/// a `*_URL`, …), trimmed and unquoted, long enough and varied enough to mask exact.
/// The pairs a caller passes are this process's environment, a client's shell environment,
/// or an MCP server's configured env — whatever the config layer exposes by name.
pub fn values_from_env_pairs(pairs: impl IntoIterator<Item = (String, String)>) -> Vec<String> {
    let mut values = Vec::new();
    for (name, value) in pairs {
        if !secret_key(&name) {
            continue;
        }
        let value = value.trim().trim_matches(|c| c == '"' || c == '\'');
        if qualifies(value) && !values.iter().any(|held: &String| held == value) {
            values.push(value.to_string());
        }
    }
    values
}

/// Whether `value` is long and varied enough to mask exactly without hitting other text.
fn qualifies(value: &str) -> bool {
    value.chars().count() >= MIN_SECRET_LENGTH && value.chars().collect::<BTreeSet<_>>().len() >= 4
}

/// The last segment of a key, split on separators and camel-case humps, lowercased:
/// `API_KEY_ID` ends in `id`, `apiKey` in `key`, `TOKEN_URL` in `url`.
fn segments(key: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut previous_lower = false;
    for character in key.chars() {
        if !character.is_alphanumeric() {
            if !current.is_empty() {
                segments.push(std::mem::take(&mut current));
            }
            previous_lower = false;
            continue;
        }
        if character.is_uppercase() && previous_lower && !current.is_empty() {
            segments.push(std::mem::take(&mut current));
        }
        previous_lower = character.is_lowercase() || character.is_ascii_digit();
        current.extend(character.to_lowercase());
    }
    if !current.is_empty() {
        segments.push(current);
    }
    segments
}

/// Keys whose values name or describe something rather than unlock it, pots' naming keys.
const NAMING_SEGMENTS: &[&str] = &[
    "name", "user", "username", "login", "email", "url", "uri", "host", "port", "region", "domain",
    "endpoint", "dir", "path", "file", "id", "type",
];

/// Whether `key` names a secret: it carries a secret word (`token`, `secret`, `password`,
/// `apikey`, …) or is itself a bare key name, and does not end in a naming segment —
/// `TOKEN_URL`, `API_KEY_ID` and `KEY_PATH` are places and names, not secrets. A public key
/// is not a secret either, though a PEM block is masked whatever name carries it.
fn secret_key(key: &str) -> bool {
    let squashed: String = key
        .chars()
        .filter(|character| character.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    if squashed.contains("publickey") {
        return false;
    }
    if let Some(last) = segments(key).last()
        && NAMING_SEGMENTS.contains(&last.as_str())
    {
        return false;
    }
    squashed.contains("apikey")
        || squashed.contains("apitoken")
        || squashed.contains("token")
        || squashed.contains("secret")
        || squashed.contains("password")
        || squashed.contains("passwd")
        || squashed.contains("credential")
        || squashed.contains("privatekey")
        || squashed.contains("sessionkey")
        || squashed.contains("signingkey")
        || squashed.contains("authkey")
        || matches!(
            squashed.as_str(),
            "key" | "accesskey" | "masterkey" | "encryptionkey"
        )
}

/// Output that streams in chunks, masked; what could be the start of a secret waits for the
/// next chunk, and [`MaskedStream::flush`] masks what is left at the end.
pub struct MaskedStream<'a> {
    masker: &'a Masker,
    held: String,
}

impl MaskedStream<'_> {
    /// This chunk masked, minus the tail that may still grow into a secret.
    pub fn write(&mut self, chunk: &str) -> String {
        let mut buffer = std::mem::take(&mut self.held);
        buffer.push_str(chunk);
        let hold = holdback_len(&buffer, self.masker);
        let (emit, held) = buffer.split_at(buffer.len() - hold);
        let emit = self.masker.mask(emit);
        self.held = held.to_string();
        emit
    }

    /// What still waits, masked, at the end of the stream.
    pub fn flush(&mut self) -> String {
        let held = std::mem::take(&mut self.held);
        self.masker.mask(&held)
    }
}

/// How much of the end of `text` waits for the next chunk: an unterminated PEM block, a
/// proper prefix of a known secret, a trailing run that may be a token's start, or a
/// secret-shaped assignment whose value has not ended yet.
fn holdback_len(text: &str, masker: &Masker) -> usize {
    let bytes = text.as_bytes();
    let mut hold = 0usize;
    if let Some(begin) = find_sub(bytes, b"-----BEGIN ")
        && find_sub(&bytes[begin..], b"-----END ").is_none()
    {
        hold = hold.max(text.len() - begin);
    }
    for value in &masker.values {
        // The longest proper prefix of the value that ends the text: a secret split at
        // any point is held whole, whatever part of it has arrived.
        let longest = value.len().min(text.len());
        for k in (1..value.len().min(longest + 1)).rev() {
            if !value.is_char_boundary(k) {
                continue;
            }
            if text.ends_with(&value[..k]) {
                hold = hold.max(k);
                break;
            }
        }
    }
    // The trailing run of token characters, which also carries `.`, `/`, `+` and `=`
    // (a JWT's dots, base64's padding), as pots' transcript hold does.
    let run_start = {
        let mut start = bytes.len();
        while start > 0
            && matches!(bytes[start - 1], b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' | b'.' | b'/' | b'+' | b'=')
        {
            start -= 1;
        }
        start
    };
    let run = &text[run_start..];
    if !run.is_empty() && may_be_token(run) {
        hold = hold.max(run.len().min(HOLD_CHARS));
    }
    if let Some(start) = assignment_tail_start(text) {
        hold = hold.max(text.len() - start);
    }
    hold.min(text.len())
}

/// The prefixes token shapes begin with; `sk-` stands for every `sk-…` provider key.
const TOKEN_PREFIXES: &[&str] = &[
    "sk-",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "xoxa-",
    "xoxb-",
    "xoxp-",
    "xoxr-",
    "xoxs-",
    "AKIA",
    "AIza",
    "eyJ",
    "mfa.",
];

/// Whether a trailing run of token characters may be, or grow into, a masked shape: it is
/// long enough to become the varied or hex run, it begins with a shape's start (in any of
/// its dotted segments), it is a shape's start itself, or it is the digits of a bot token
/// whose colon and body have not arrived yet.
fn may_be_token(run: &str) -> bool {
    if run.chars().count() >= 40 {
        return true;
    }
    if TOKEN_PREFIXES
        .iter()
        .any(|prefix| run.starts_with(prefix) || prefix.starts_with(run))
    {
        return true;
    }
    if run.split('.').any(|segment| {
        TOKEN_PREFIXES
            .iter()
            .any(|prefix| segment.starts_with(prefix) || prefix.starts_with(segment))
    }) {
        return true;
    }
    if let Some((digits, _)) = run.split_once(':')
        && (8..=12).contains(&digits.len())
        && digits.bytes().all(|byte| byte.is_ascii_digit())
    {
        return true;
    }
    false
}

/// The start of a secret-shaped assignment, authorization header or bearer token whose
/// value runs to the end of `text` without ending: the next chunk may complete it, so it
/// waits. Only the last stretch is searched; a value longer than that is emitted masked
/// once its first stretch has been held and joined to what follows.
fn assignment_tail_start(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let from = bytes.len().saturating_sub(1024);
    let mut i = from;
    while i < bytes.len() {
        if !(bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
            || (i > 0
                && (bytes[i - 1].is_ascii_alphanumeric()
                    || bytes[i - 1] == b'_'
                    || bytes[i - 1] == b'-'
                    || bytes[i - 1] == b'.'))
        {
            i += 1;
            continue;
        }
        if assignment_to_end(text, i).is_some() {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Whether an assignment at `start` reaches the end of `text` unterminated (its value has
/// not met a terminator or a closing quote yet), as [`mask_assignments`] would parse it.
fn assignment_to_end(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut key_end = start;
    while key_end < bytes.len()
        && (bytes[key_end].is_ascii_alphanumeric() || matches!(bytes[key_end], b'_' | b'-' | b'.'))
    {
        key_end += 1;
    }
    while key_end > start && matches!(bytes[key_end - 1], b'.' | b'-') {
        key_end -= 1;
    }
    let key = &text[start..key_end];
    let squashed: String = key
        .chars()
        .filter(|character| character.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    let bearer = squashed == "bearer" || squashed == "basic";
    let header = matches!(
        squashed.as_str(),
        "authorization" | "proxyauthorization" | "cookie" | "setcookie"
    );
    if !bearer && !header && !secret_key(key) {
        return None;
    }
    let mut i = key_end;
    while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
        i += 1;
    }
    if bearer {
        // `Bearer <value…>` with no colon: the value is what follows the word.
        if i == key_end {
            return None;
        }
    } else {
        if i >= bytes.len() || (bytes[i] != b'=' && bytes[i] != b':') {
            return None;
        }
        if bytes[i] == b'=' && matches!(bytes.get(i + 1), Some(b'=') | Some(b'>')) {
            return None;
        }
        if bytes[i] == b':' && bytes.get(i + 1) == Some(&b'=') {
            return None;
        }
        i += 1;
        while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
            i += 1;
        }
        if squashed.contains("authorization") {
            let scheme_end = run_end(bytes, i, |byte| byte.is_ascii_alphabetic() || byte == b'-');
            let scheme = &text[i..scheme_end];
            if is_auth_scheme(scheme)
                && scheme_end < bytes.len()
                && (bytes[scheme_end] == b' ' || bytes[scheme_end] == b'\t')
            {
                i = scheme_end;
                while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
                    i += 1;
                }
            }
        }
    }
    if i < bytes.len() && (bytes[i] == b'"' || bytes[i] == b'\'') {
        let quote = bytes[i];
        i += 1;
        while i < bytes.len() {
            if bytes[i] == b'\\' {
                i += 2;
                continue;
            }
            if bytes[i] == quote {
                return None;
            }
            i += 1;
        }
        return Some(bytes.len());
    }
    while i < bytes.len() {
        if is_value_terminator(bytes[i]) {
            return None;
        }
        i += 1;
    }
    Some(bytes.len())
}

/// The shape layer over one text: PEM blocks, authorization headers, URL credentials,
/// secret assignments, then token shapes. Each pass sees the previous pass's output, and
/// [`MASK`] itself matches none of the shapes, so the passes compose without re-masking.
fn mask_shapes(text: &str) -> String {
    let masked = mask_pem(text);
    let masked = mask_headers(&masked);
    let masked = mask_url_credentials(&masked);
    let masked = mask_assignments(&masked);
    mask_token_shapes(&masked)
}

/// PEM blocks, whole: from a `-----BEGIN <label>-----` line through its END line. An
/// unterminated block (a key file a read truncated) masks the header and the base64 body
/// lines that follow it, and leaves the prose after it alone.
fn mask_pem(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if !text[i..].starts_with("-----BEGIN ") {
            i += char_len(text, i);
            continue;
        }
        let label_start = i + "-----BEGIN ".len();
        let Some(header_rel) = find_sub(&bytes[label_start..], b"-----") else {
            break;
        };
        let label = &text[label_start..label_start + header_rel];
        if label.is_empty()
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b' ')
        {
            i += char_len(text, i);
            continue;
        }
        let after_header = label_start + header_rel + 5;
        let end = match find_sub(&bytes[after_header..], b"-----END ") {
            Some(end_rel) => {
                let end_start = after_header + end_rel;
                find_sub(&bytes[end_start + "-----END ".len()..], b"-----")
                    .map(|close_rel| end_start + "-----END ".len() + close_rel + 5)
            }
            None => None,
        };
        let end = end.unwrap_or_else(|| unterminated_pem_end(text, after_header));
        out.push_str(&text[copied..i]);
        out.push_str(MASK);
        copied = end;
        i = end;
    }
    out.push_str(&text[copied..]);
    out
}

/// The end of an unterminated PEM block: its header line and the blank, base64 and
/// header (`Proc-Type: …`) lines of its body. The newline ending the last masked line is
/// not consumed.
fn unterminated_pem_end(text: &str, after_header: usize) -> usize {
    let bytes = text.as_bytes();
    let mut end = after_header;
    while end < bytes.len() && bytes[end] != b'\n' {
        end += 1;
    }
    loop {
        let line_start = if end < bytes.len() { end + 1 } else { end };
        if line_start >= bytes.len() {
            return end;
        }
        let mut line_end = line_start;
        while line_end < bytes.len() && bytes[line_end] != b'\n' {
            line_end += 1;
        }
        let line = text[line_start..line_end].trim();
        let body = line.is_empty()
            || (line.len() >= 12
                && line.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'=')
                }))
            || (line.contains(": ")
                && line.split(':').next().is_some_and(|name| {
                    !name.is_empty()
                        && name
                            .bytes()
                            .all(|byte| byte.is_ascii_alphabetic() || byte == b'-')
                }));
        if !body {
            return end;
        }
        end = line_end;
    }
}

/// `Authorization` and `Proxy-Authorization` headers (with an optional scheme word),
/// `Cookie`/`Set-Cookie` headers, and a bare `Bearer`/`Basic` token. A value under
/// [`MIN_SECRET_LENGTH`] stays: `Authorization: bearer of common sense` is a sentence.
fn mask_headers(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    'scan: while i < bytes.len() {
        if !word_boundary(bytes, i) {
            i += char_len(text, i);
            continue;
        }
        // Cookie headers: the value is the rest of the line.
        let cookie_len = ["set-cookie", "cookie"]
            .iter()
            .find(|name| starts_ci(bytes, i, name))
            .map(|name| name.len());
        if let Some(name_len) = cookie_len {
            let mut j = i + name_len;
            while j < bytes.len() && (bytes[j] == b' ' || bytes[j] == b'\t') {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b':' {
                j += 1;
                while j < bytes.len() && (bytes[j] == b' ' || bytes[j] == b'\t') {
                    j += 1;
                }
                let mut line_end = j;
                while line_end < bytes.len() && bytes[line_end] != b'\n' {
                    line_end += 1;
                }
                let value_end = trim_cr(text, j, line_end);
                if value_end - j >= MIN_SECRET_LENGTH {
                    out.push_str(&text[copied..j]);
                    out.push_str(MASK);
                    copied = value_end;
                    i = value_end;
                    continue;
                }
            }
        }
        // Authorization headers.
        let auth_len = ["proxy-authorization", "authorization"]
            .iter()
            .find(|name| starts_ci(bytes, i, name))
            .map(|name| name.len());
        if let Some(name_len) = auth_len {
            let mut j = i + name_len;
            while j < bytes.len() && (bytes[j] == b' ' || bytes[j] == b'\t') {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b':' {
                j += 1;
                while j < bytes.len() && (bytes[j] == b' ' || bytes[j] == b'\t') {
                    j += 1;
                }
                let scheme_end =
                    run_end(bytes, j, |byte| byte.is_ascii_alphabetic() || byte == b'-');
                let mut value_start = j;
                if is_auth_scheme(&text[j..scheme_end])
                    && scheme_end < bytes.len()
                    && (bytes[scheme_end] == b' ' || bytes[scheme_end] == b'\t')
                {
                    value_start = scheme_end;
                    while value_start < bytes.len()
                        && (bytes[value_start] == b' ' || bytes[value_start] == b'\t')
                    {
                        value_start += 1;
                    }
                }
                let value_end = run_end(bytes, value_start, |byte| !is_value_terminator(byte));
                if value_end - value_start >= MIN_SECRET_LENGTH {
                    out.push_str(&text[copied..value_start]);
                    out.push_str(MASK);
                    copied = value_end;
                    i = value_end;
                    continue;
                }
            }
        }
        // A bare scheme word: `Bearer <token>`, `Basic <base64>`.
        for scheme in ["bearer", "basic"] {
            if starts_ci(bytes, i, scheme) {
                let mut j = i + scheme.len();
                let spaced = j < bytes.len() && (bytes[j] == b' ' || bytes[j] == b'\t');
                while j < bytes.len() && (bytes[j] == b' ' || bytes[j] == b'\t') {
                    j += 1;
                }
                if spaced {
                    let value_end = run_end(bytes, j, |byte| !is_value_terminator(byte));
                    if value_end - j >= MIN_SECRET_LENGTH {
                        out.push_str(&text[copied..j]);
                        out.push_str(MASK);
                        copied = value_end;
                        i = value_end;
                        continue 'scan;
                    }
                }
                break;
            }
        }
        i += char_len(text, i);
    }
    out.push_str(&text[copied..]);
    out
}

/// The scheme words an authorization header may carry before its credential.
fn is_auth_scheme(word: &str) -> bool {
    word.eq_ignore_ascii_case("bearer")
        || word.eq_ignore_ascii_case("basic")
        || word.eq_ignore_ascii_case("digest")
        || word.eq_ignore_ascii_case("token")
        || word.eq_ignore_ascii_case("apikey")
        || word.eq_ignore_ascii_case("api-key")
}

/// Credentials embedded in a URL: the password of `scheme://user:password@host`. A
/// userinfo with no password is masked only when it is long enough to be a token carried
/// as a username.
fn mask_url_credentials(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    let mut search = 0usize;
    while let Some(rel) = find_sub(&bytes[search..], b"://") {
        let authority = search + rel + 3;
        let mut authority_end = authority;
        while authority_end < bytes.len()
            && !matches!(
                bytes[authority_end],
                b'/' | b'?' | b'#' | b'"' | b'\'' | b'<' | b'>' | b'`'
            )
            && !bytes[authority_end].is_ascii_whitespace()
        {
            authority_end += 1;
        }
        let at = (authority..authority_end)
            .rev()
            .find(|&index| bytes[index] == b'@');
        let Some(at) = at else {
            search = authority_end.max(authority);
            continue;
        };
        let (mask_start, mask_end) = match (authority..at).find(|&index| bytes[index] == b':') {
            Some(colon) if colon + 1 < at => (colon + 1, at),
            _ if at - authority >= 20 => (authority, at),
            _ => {
                search = authority_end;
                continue;
            }
        };
        out.push_str(&text[copied..mask_start]);
        out.push_str(MASK);
        copied = mask_end;
        search = mask_end;
    }
    out.push_str(&text[copied..]);
    out
}

/// Assignments whose key names a secret: `KEY=value`, `key: value`, `"api_key": "value"`,
/// `X-Api-Key: value`, `?token=value`. The key, separator and quotes stay; the value goes.
/// A value under [`MIN_SECRET_LENGTH`], a `${…}` reference, an already-masked value, a
/// call (`password = hash(…)`), and an unquoted ordinary identifier are left alone.
fn mask_assignments(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if !(bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
            || (i > 0 && is_key_char(bytes[i - 1]))
        {
            i += char_len(text, i);
            continue;
        }
        let key_end = {
            let mut end = run_end(bytes, i, is_key_char);
            while end > i && matches!(bytes[end - 1], b'.' | b'-') {
                end -= 1;
            }
            end
        };
        let key = &text[i..key_end];
        let mut j = key_end;
        // A quoted key (`"api_key": "…"`) closes before the separator.
        if matches!(bytes.get(j), Some(b'"' | b'\'')) {
            j += 1;
        }
        while j < bytes.len() && (bytes[j] == b' ' || bytes[j] == b'\t') {
            j += 1;
        }
        if j >= bytes.len()
            || (bytes[j] != b'=' && bytes[j] != b':')
            || (bytes[j] == b'=' && matches!(bytes.get(j + 1), Some(b'=') | Some(b'>')))
            || (bytes[j] == b':' && bytes.get(j + 1) == Some(&b'='))
        {
            i = key_end.max(i + 1);
            continue;
        }
        // A `://` is a URL scheme separator, not an assignment, whatever the key was.
        if bytes[j] == b':' && bytes.get(j + 1) == Some(&b'/') && bytes.get(j + 2) == Some(&b'/') {
            i = key_end;
            continue;
        }
        let mut value_start = j + 1;
        while value_start < bytes.len()
            && (bytes[value_start] == b' ' || bytes[value_start] == b'\t')
        {
            value_start += 1;
        }
        let (bare_start, quoted) = match bytes.get(value_start) {
            Some(quote @ (b'"' | b'\'')) => (value_start + 1, Some(*quote)),
            _ => (value_start, None),
        };
        let value_end = match quoted {
            Some(quote) => {
                let mut end = bare_start;
                while end < bytes.len() {
                    if bytes[end] == b'\\' {
                        end += 2;
                        continue;
                    }
                    if bytes[end] == quote {
                        break;
                    }
                    end += 1;
                }
                end.min(bytes.len())
            }
            None => run_end(bytes, bare_start, |byte| !is_value_terminator(byte)),
        };
        let value = &text[bare_start..value_end];
        let called = quoted.is_none() && bytes.get(value_end) == Some(&b'(');
        if secret_key(key)
            && !called
            && value.chars().count() >= MIN_SECRET_LENGTH
            && looks_like_secret_value(value, quoted.is_some())
            && !value.starts_with("${")
            && !value.starts_with("$(")
            && !value.starts_with(MASK)
        {
            out.push_str(&text[copied..bare_start]);
            out.push_str(MASK);
            copied = value_end;
            i = value_end;
            continue;
        }
        i = key_end;
    }
    out.push_str(&text[copied..]);
    out
}

/// Whether an assignment value is a secret rather than an ordinary word a reader of the
/// output still needs: a quoted value of eight or more characters is the value; an
/// unquoted one must carry a digit or a token symbol, or be long, so that a page of code
/// or configuration naming things keeps its words.
fn looks_like_secret_value(value: &str, quoted: bool) -> bool {
    if quoted {
        return true;
    }
    let has_digit = value.bytes().any(|byte| byte.is_ascii_digit());
    let has_symbol = value.bytes().any(|byte| {
        matches!(
            byte,
            b'-' | b'_'
                | b'+'
                | b'/'
                | b'='
                | b'.'
                | b':'
                | b'@'
                | b'#'
                | b'%'
                | b'!'
                | b'*'
                | b'?'
        )
    });
    has_digit || has_symbol || value.chars().count() >= 16
}

/// The token shapes pots knows, plus bot-token shapes (Discord, Telegram): matched at a
/// word boundary, longest first by construction — a prefixed shape is tried before the
/// generic long run it is also an instance of.
fn mask_token_shapes(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_alphanumeric() && word_boundary(bytes, i)
            && let Some(end) = token_shape_end(text, i)
        {
            out.push_str(&text[copied..i]);
            out.push_str(MASK);
            copied = end;
            i = end;
            continue;
        }
        i += char_len(text, i);
    }
    out.push_str(&text[copied..]);
    out
}

/// The end of the token shape starting at `start`, when one does: pots' shapes first.
fn token_shape_end(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let rest = &text[start..];
    // OpenAI and its kin, GitHub's, Slack's, AWS's, Google's, Discord's, a JWT.
    for (prefix, charset, minimum) in [
        ("sk-", TokenChars::Token, 12usize),
        ("ghp_", TokenChars::Alnum, 20),
        ("gho_", TokenChars::Alnum, 20),
        ("ghu_", TokenChars::Alnum, 20),
        ("ghs_", TokenChars::Alnum, 20),
        ("ghr_", TokenChars::Alnum, 20),
        ("github_pat_", TokenChars::TokenOrUnderscore, 20),
        ("AIza", TokenChars::Token, 30),
        ("mfa.", TokenChars::Token, 60),
    ] {
        if let Some(after) = rest.strip_prefix(prefix) {
            let end = start
                + prefix.len()
                + after
                    .bytes()
                    .take_while(|byte| charset.contains(*byte))
                    .count();
            if end - (start + prefix.len()) >= minimum {
                return Some(end);
            }
        }
    }
    if bytes[start..].starts_with(b"xox")
        && matches!(bytes.get(start + 3), Some(b'a' | b'b' | b'p' | b'r' | b's'))
        && bytes.get(start + 4) == Some(&b'-')
    {
        let end = run_end(bytes, start + 5, |byte| {
            byte.is_ascii_alphanumeric() || byte == b'-'
        });
        if end - (start + 5) >= 10 {
            return Some(end);
        }
    }
    if rest.starts_with("AKIA") {
        let following = &bytes[start + 4..];
        if following.len() >= 16
            && following[..16]
                .iter()
                .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
        {
            return Some(start + 20);
        }
    }
    // A JWT: `eyJ…` and one or two further segments of eight or more.
    let segments = dotted_segments(text, start);
    if rest.starts_with("eyJ")
        && segments.len() >= 2
        && segments[0].1 - segments[0].0 >= 8
        && segments[1].1 - segments[1].0 >= 8
    {
        // One further segment, or two when the third also qualifies; a short third
        // segment is not part of the match, as the {1,2} quantifier leaves it.
        let end = if segments.len() == 3 && segments[2].1 - segments[2].0 >= 8 {
            segments[2].1
        } else {
            segments[1].1
        };
        return Some(end);
    }
    // A Discord bot or user token: a 23–28 character id segment, a 6-character segment,
    // and a third of 27 or more. Four dotted segments are a file name or a version, not
    // this shape.
    if segments.len() == 3
        && (23..=28).contains(&(segments[0].1 - segments[0].0))
        && segments[1].1 - segments[1].0 == 6
        && segments[2].1 - segments[2].0 >= 27
    {
        return Some(segments[2].1);
    }
    // A Telegram bot token: a bot id, a colon, and 35 or more token characters.
    let digit_end = run_end(bytes, start, |byte| byte.is_ascii_digit());
    if (8..=12).contains(&(digit_end - start)) && bytes.get(digit_end) == Some(&b':') {
        let end = run_end(bytes, digit_end + 1, is_token_char);
        if end - (digit_end + 1) >= 35 {
            return Some(end);
        }
    }
    // The generic runs: a long lowercase hex run (a hash of a token is not one, and 64 is
    // the token-taking size), and a long run of mixed case and digits (base64 of random
    // bytes rather than a name — a commit SHA is one case and stays readable).
    let run_end = run_end(bytes, start, is_token_char);
    let run = &text[start..run_end];
    if run.len() >= 64
        && run
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Some(run_end);
    }
    if run.len() >= 40 && varied(run) {
        return Some(run_end);
    }
    None
}

/// The dotted token segments starting at `start`: `(begin, end)` byte ranges of the token
/// characters between dots, at most three — a JWT or a bot token has three parts.
fn dotted_segments(text: &str, start: usize) -> Vec<(usize, usize)> {
    let bytes = text.as_bytes();
    let mut segments = Vec::new();
    let mut i = start;
    loop {
        let end = run_end(bytes, i, is_token_char);
        segments.push((i, end));
        if segments.len() == 3 || bytes.get(end) != Some(&b'.') {
            return segments;
        }
        i = end + 1;
    }
}

#[derive(Clone, Copy)]
enum TokenChars {
    Token,
    Alnum,
    TokenOrUnderscore,
}

impl TokenChars {
    fn contains(self, byte: u8) -> bool {
        match self {
            TokenChars::Token => is_token_char(byte),
            TokenChars::Alnum => byte.is_ascii_alphanumeric(),
            TokenChars::TokenOrUnderscore => byte.is_ascii_alphanumeric() || byte == b'_',
        }
    }
}

/// A run that looks like base64 of random bytes rather than a name or a hash: mixed case
/// and a digit, at 40 and up.
fn varied(run: &str) -> bool {
    run.bytes().any(|byte| byte.is_ascii_digit())
        && run.bytes().any(|byte| byte.is_ascii_lowercase())
        && run.bytes().any(|byte| byte.is_ascii_uppercase())
}

/// Whether `bytes[i]` is a word boundary for a shape: what precedes it is not a word
/// character, so the middle of a longer word is never a shape's start.
fn word_boundary(bytes: &[u8], i: usize) -> bool {
    i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')
}

fn is_token_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'
}

fn is_key_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
}

/// Where an unquoted assignment value ends: whitespace, a separator, a quote, a bracket
/// or a shell control. A colon or slash inside a value — a URL, a path — does not end it.
fn is_value_terminator(byte: u8) -> bool {
    byte.is_ascii_whitespace()
        || matches!(
            byte,
            b',' | b';'
                | b'&'
                | b'|'
                | b'"'
                | b'\''
                | b'`'
                | b'<'
                | b'>'
                | b'['
                | b']'
                | b'{'
                | b'}'
                | b'('
                | b')'
        )
}

fn run_end(bytes: &[u8], mut i: usize, take: impl Fn(u8) -> bool) -> usize {
    while i < bytes.len() && take(bytes[i]) {
        i += 1;
    }
    i
}

fn find_sub(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn starts_ci(bytes: &[u8], i: usize, word: &str) -> bool {
    bytes.len().saturating_sub(i) >= word.len()
        && bytes[i..i + word.len()].eq_ignore_ascii_case(word.as_bytes())
}

fn trim_cr(text: &str, start: usize, mut end: usize) -> usize {
    if end > start && text.as_bytes()[end - 1] == b'\r' {
        end -= 1;
    }
    end
}

fn char_len(text: &str, i: usize) -> usize {
    text[i..]
        .chars()
        .next()
        .expect("within the text")
        .len_utf8()
}

/// The shell environment a session greets with, as maskable pairs: its secret-named
/// values join the server's known values for that connection. A convenience over
/// [`Masker::from_env_pairs`] for the one map a session carries.
pub fn masker_for_session(shell_env: &BTreeMap<String, String>) -> Masker {
    Masker::from_env_pairs(
        shell_env
            .iter()
            .map(|(name, value)| (name.clone(), value.clone())),
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const TOKEN: &str = "chat-token-0123456789";

    #[test]
    fn masks_the_shapes_a_provider_a_forge_and_a_cloud_hand_out() {
        let tokens = [
            "sk-proj-AbCdEfGhIjKlMnOpQrStUvWx".to_string(),
            format!("ghp_{}", "Ab1".repeat(12)),
            format!("github_pat_{}", "11ABCDEFG0123456789_abcdefghijklmnop"),
            "xoxb-1234567890-abcdefABCDEF".to_string(),
            "AKIAIOSFODNN7EXAMPLE".to_string(),
            format!("AIza{}", "Ab1-".repeat(10)),
            "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcdefghijklmnop".to_string(),
        ];
        for token in &tokens {
            assert_eq!(
                mask_tokens(&format!("the value {token} here")),
                format!("the value {MASK} here"),
                "{token}"
            );
        }
    }

    #[test]
    fn masks_bot_tokens() {
        let discord = format!("{}.Ab12Cd.{}", "A".repeat(24), "B".repeat(27));
        let mfa = format!("mfa.{}", "C".repeat(70));
        let telegram = format!("123456789:{}", "d".repeat(35));
        for token in [discord, mfa, telegram] {
            assert_eq!(
                mask_tokens(&format!("bot {token} end")),
                format!("bot {MASK} end"),
                "{token}"
            );
        }
        let too_short_id = format!("1234567:{}", "d".repeat(35));
        assert_eq!(mask_tokens(&too_short_id), too_short_id);
    }

    #[test]
    fn masks_a_long_varied_run_and_a_hex_token_but_leaves_a_commit_sha() {
        let run = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789abcd";
        assert_eq!(mask_tokens(&format!("key {run}")), format!("key {MASK}"));
        let hex = "0123456789abcdef".repeat(4);
        assert_eq!(
            mask_tokens(&format!("key {hex} x")),
            format!("key {MASK} x")
        );
        let sha = "4bf92f3577b34da6a3ce929d0e0e4736f33d0d0a";
        assert_eq!(
            mask_tokens(&format!("commit {sha}")),
            format!("commit {sha}")
        );
        assert_eq!(
            mask_tokens("kaguya-fedora-actions-runner-2026"),
            "kaguya-fedora-actions-runner-2026"
        );
        assert_eq!(
            mask_tokens("id 550e8400-e29b-41d4-a716-446655440000 end"),
            "id 550e8400-e29b-41d4-a716-446655440000 end"
        );
    }

    #[test]
    fn masks_secret_assignments_and_leaves_ordinary_ones() {
        let cases: &[(&str, &str)] = &[
            (
                "SHOP_API_KEY=shop-key-0123456789abcdef",
                "SHOP_API_KEY=[secret]",
            ),
            (
                "export PASSWORD=\"hunter2-but-longer\"",
                "export PASSWORD=\"[secret]\"",
            ),
            (
                "{\"api_key\": \"abcdefghij\", \"count\": 3}",
                "{\"api_key\": \"[secret]\", \"count\": 3}",
            ),
            ("X-Api-Key: abcdefgh1234", "X-Api-Key: [secret]"),
            (
                "GET /x?token=tok-0123456789ab&ok=1",
                "GET /x?token=[secret]&ok=1",
            ),
            ("password: correcthorsebatterystaple", "password: [secret]"),
            // Short values, naming keys and ordinary assignments stay readable.
            ("password=abc123", "password=abc123"),
            ("token=short", "token=short"),
            (
                "TOKEN_URL=https://example.com/token/0123456789",
                "TOKEN_URL=https://example.com/token/0123456789",
            ),
            ("API_KEY_ID=A0123456789B", "API_KEY_ID=A0123456789B"),
            (
                "KEY_PATH=/etc/secrets/shop.key",
                "KEY_PATH=/etc/secrets/shop.key",
            ),
            ("retries=3", "retries=3"),
            (
                "output_dir=/var/tmp/some/long/path",
                "output_dir=/var/tmp/some/long/path",
            ),
            (
                "password = hashPassword(password)",
                "password = hashPassword(password)",
            ),
            ("API_KEY=${API_KEY:?}", "API_KEY=${API_KEY:?}"),
        ];
        for (input, expected) in cases {
            assert_eq!(mask_tokens(input), *expected, "{input}");
        }
    }

    #[test]
    fn masks_authorization_cookie_and_url_credentials() {
        assert_eq!(
            mask_tokens("Authorization: Bearer abcdefgh12345678"),
            "Authorization: Bearer [secret]"
        );
        assert_eq!(
            mask_tokens("authorization: Token abcdefgh12345678"),
            "authorization: Token [secret]"
        );
        assert_eq!(
            mask_tokens("Authorization: abcdefgh12345678"),
            "Authorization: [secret]"
        );
        assert_eq!(
            mask_tokens("Authorization: bearer of common sense"),
            "Authorization: bearer of common sense"
        );
        assert_eq!(mask_tokens("Bearer abcdefgh12345678"), "Bearer [secret]");
        assert_eq!(
            mask_tokens("Cookie: session=abcdefgh12345678; Path=/"),
            "Cookie: [secret]"
        );
        assert_eq!(
            mask_tokens("clone https://deploy:hunter2pass@git.example.com/repo.git"),
            "clone https://deploy:[secret]@git.example.com/repo.git"
        );
        assert_eq!(
            mask_tokens("see https://user@example.com/x"),
            "see https://user@example.com/x"
        );
    }

    #[test]
    fn masks_pem_blocks_whole_and_unterminated_bodies() {
        let block =
            "before\n-----BEGIN PRIVATE KEY-----\nQUJDREVGR0g=\n-----END PRIVATE KEY-----\nafter\n";
        assert_eq!(mask_tokens(block), "before\n[secret]\nafter\n");
        let body = "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVphYmNkZWYweHl6";
        let cut = format!("-----BEGIN RSA PRIVATE KEY-----\n{body}\nnot a key line\ntail\n");
        assert_eq!(mask_tokens(&cut), "[secret]\nnot a key line\ntail\n");
    }

    #[test]
    fn masks_known_values_exactly_and_skips_names_and_short_values() {
        let masker = Masker::from_env_pairs([
            ("SHOP_TOKEN".to_string(), TOKEN.to_string()),
            ("BANK_ACCOUNT_NAME".to_string(), "COLIN ZHENG".to_string()),
            ("SLACK_APP_ID".to_string(), "A0123456789".to_string()),
            ("PIN".to_string(), "1234".to_string()),
            ("PASSWORD".to_string(), "\"hunter2-but-longer\"".to_string()),
        ]);
        assert_eq!(
            masker.mask(&format!("the {TOKEN} here")),
            "the [secret] here"
        );
        assert_eq!(masker.mask("hunter2-but-longer"), "[secret]");
        assert_eq!(
            masker.mask("COLIN ZHENG and A0123456789"),
            "COLIN ZHENG and A0123456789"
        );
        assert!(
            !format!("{masker:?}").contains(TOKEN),
            "a masker's debug names a count, never a value"
        );
        let short = Masker::with_values(["short".to_string()]);
        assert_eq!(short.mask("a short thing"), "a short thing");
    }

    #[test]
    fn masks_values_recursively_but_not_image_data() {
        let masker = Masker::with_values([TOKEN.to_string()]);
        let data = "Ab1".repeat(30);
        let value = json!({
            "output": format!("token={TOKEN}"),
            "exitCode": 0,
            "img": {"type": "image", "data": data, "mimeType": "image/png"},
            "list": ["sk-proj-AbCdEfGhIjKlMnOpQrStUvWx"],
        });
        let masked = masker.mask_value(&value);
        assert_eq!(masked["output"], json!("token=[secret]"));
        assert_eq!(masked["exitCode"], json!(0));
        assert_eq!(
            masked["img"]["data"],
            json!(data),
            "image bytes are not text"
        );
        assert_eq!(masked["list"][0], json!("[secret]"));
    }

    #[test]
    fn a_stream_masks_a_known_secret_split_between_chunks() {
        // The known value here is a Slack-shaped token, split as pots' own test splits it.
        let slack = "xoxb-1234567890-abcdefABCDEF";
        let masker = Masker::with_values([slack.to_string()]);
        let mut stream = masker.stream();
        let parts = [
            stream.write("line one\nxoxb-1234"),
            stream.write("567890-abcdefABCDEF and x"),
            stream.write("ox"),
            stream.write("y\n"),
            stream.flush(),
        ];
        assert_eq!(
            parts[0], "line one\n",
            "only what could start a secret waits"
        );
        assert_eq!(parts.join(""), "line one\n[secret] and xoxy\n");
        assert!(!parts.join("").contains("1234"));
    }

    #[test]
    fn a_stream_masks_a_shape_and_an_assignment_split_between_chunks() {
        let empty = Masker::new();
        let mut stream = empty.stream();
        let first = stream.write("key sk-proj-AbCd");
        let second = stream.write("EfGhIjKlMnOpQrStUvWx end");
        assert_eq!(first, "key ", "the token's start waits");
        assert_eq!(format!("{first}{second}"), "key [secret] end");
        assert_eq!(stream.flush(), "");

        let mut stream = empty.stream();
        let first = stream.write("password=abc");
        let second = stream.write("12345678 done");
        assert_eq!(first, "", "an assignment whose value has not ended waits");
        assert_eq!(second, "password=[secret] done");

        let mut stream = empty.stream();
        assert_eq!(stream.write("plain tail"), "plain tail");
        assert_eq!(stream.flush(), "");
    }
}
