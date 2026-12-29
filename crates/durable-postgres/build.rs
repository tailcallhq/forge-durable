// `embed_migrations!` does not make Cargo watch the directory, so a new
// migration would otherwise be left out until something else forces a rebuild.
fn main() {
    println!("cargo:rerun-if-changed=migrations");
}
