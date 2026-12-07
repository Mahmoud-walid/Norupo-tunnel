use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The contract lives inside this crate, not at the workspace root, so that
    // the published crate is self-contained: `cargo publish` only packages
    // files below the crate directory, and a build script that reaches up into
    // the workspace builds from git but fails for everyone installing from
    // crates.io.
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let proto_root = manifest_dir.join("proto");
    let proto_file = proto_root.join("norupo").join("v1").join("tunnel.proto");

    // Rebuild whenever the contract changes.
    println!("cargo:rerun-if-changed={}", proto_file.display());
    println!("cargo:rerun-if-changed=build.rs");

    // Vendor `protoc` so that building Norupo never requires a system protobuf
    // compiler. This is what keeps `cargo install norupo` working identically
    // on Windows, macOS and every Linux distro we ship to.
    if std::env::var_os("PROTOC").is_none() {
        std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?);
    }

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .bytes(".")
        .compile_protos(&[proto_file], &[proto_root])?;

    Ok(())
}
