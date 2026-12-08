agent in rust

Storage: namespace `tsukuyomi`, database `kaguya` — the schema is in
`schema/migrations/`, applied with `tsukuyomi migrate`, and written as Rust types (one struct
per table, `SurrealValue`) in `crates/tsukuyomi-store/src/model/`. Why each table and each
shape is the way it is: [docs/storage.md](docs/storage.md).
