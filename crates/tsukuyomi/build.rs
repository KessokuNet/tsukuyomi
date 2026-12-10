fn main() {
    // `embed_schema!` puts each file's bytes into the binary with `include_str!`, so cargo
    // rebuilds when one of them changes. A *new* file is a change to the directory instead,
    // which `include_str!` does not track: without this line a schema file could be added and
    // never reach the binary, which is the drift the embedding exists to prevent.
    println!("cargo:rerun-if-changed=../../database/schema");
}
