// recompile quand la migration d'une copie change
fn main() {
    println!("cargo::rerun-if-changed=src/iam/database");
}
