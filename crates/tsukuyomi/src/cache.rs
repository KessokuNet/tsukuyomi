//! The per-user cache directory: where the bot keeps what it writes for itself.
//!
//! One rule, several users (the shipped skills' write-out, the inline image
//! cache): `$XDG_CACHE_HOME/tsukuyomi`, else `~/.cache/tsukuyomi`. Nothing
//! durable lives here; a deployment that cares gives the bot a persistent
//! `XDG_CACHE_HOME`, and one that does not loses only what can be rebuilt.

use std::path::PathBuf;

/// The bot's cache root, when a home is known: `$XDG_CACHE_HOME/tsukuyomi`
/// (only an absolute one, as XDG says), else `~/.cache/tsukuyomi`.
pub fn root() -> Option<PathBuf> {
    let cache = std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| std::env::home_dir().map(|home| home.join(".cache")))?;
    Some(cache.join("tsukuyomi"))
}
