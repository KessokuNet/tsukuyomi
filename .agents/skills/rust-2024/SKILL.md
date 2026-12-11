---
name: rust-2024
description: >-
  How to write Rust in this workspace: edition 2024, the idioms it changed,
  which 2018-era workarounds are no longer needed and which are still required.
  Use when adding or reviewing code, or when a `#[async_trait]`, an elided
  lifetime, a `Box<dyn Future>` or a lint question comes up.
---

# Rust, edition 2024

This workspace is `edition = "2024"` (`Cargo.toml`). Write the edition's shape, not the
2018 workarounds it made unnecessary.

## What the edition changed

* **`impl Trait` captures every in-scope lifetime** (an RPIT in 2024 behaves like the old
  `+ '_`). Narrow it deliberately with `use<'a>` when the return value must not borrow
  something, rather than adding lifetimes by hand.
* **`unsafe_op_in_unsafe_fn` is warn.** An `unsafe fn` body still needs `unsafe { }`
  around each operation. `unsafe extern "C" { … }` is required; a bare `extern` block is
  refused.
* **`gen` is a reserved word.** It is not an identifier any more.
* **`if let` temporaries drop at the end of the `if let`**, not the enclosing block.
* **`let` chains** (`if a && let Some(b) = c`) are stable and already used here.

## Async, and where `#[async_trait]` stays

`async fn` in traits has been stable since 1.75, so prefer it — except behind a pointer,
and with one caveat even without one. `async fn` makes a trait **not dyn compatible**
(E0038: "…because method `run` is `async`"). `Platform` is held as `Arc<dyn Platform>` so
one process can serve several surfaces, which is why `#[async_trait]` boxes that one
future. The same split decides every other trait here.

Without a `dyn`, the reason to write the return type out is `Send`. An `async fn` in a
trait promises nothing about auto traits, so a spawned turn is refused; `Turns` therefore
says

```rust
fn turn(&self, …) -> impl Future<Output = Result<String, TurnError>> + Send;
```

while its implementations still write `async fn turn(…)`. That is the pattern for any
generic trait whose futures cross a `tokio::spawn`.

## `const fn` in a trait impl does not exist

E0379: "functions in trait impls cannot be declared const". It is not an edition matter
and `const_trait_impl` is still unstable. An associated const is the compile-time
alternative, but it cannot be read through `dyn Trait`, so it does not help a trait that
is used as an object. If a value is a constant, say so in the type — `&'static str`
rather than `&str` — not by marking the method `const`.

## Lints

Workspace lints live in `Cargo.toml` and every crate opts in with `[lints] workspace =
"true"`. `rust_2018_idioms` is on, which is what flags a hidden lifetime
(`Formatter` rather than `Formatter<'_>`) and an explicit `where T: 'a` that the
compiler already knows. Do not add `#[allow]` to silence it: write the parameter.

## Checking a change

`cargo check --workspace --all-targets` for the compiler and the idiom lints,
`cargo test --workspace` before a commit, both through pueue as `AGENTS.md` says.
