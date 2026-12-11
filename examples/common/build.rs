// Rebuild when a shadow migration changes.
fn main() {
    println!("cargo::rerun-if-changed=src/iam/database");
}
