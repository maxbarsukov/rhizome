use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("proto");

    let protos = [
        "rhizome/v1/common.proto",
        "rhizome/v1/api.proto",
        "rhizome/v1/internal.proto",
        "rhizome/v1/raft.proto",
        "rhizome/v1/control.proto",
        "rhizome/v1/metastore.proto",
        "rhizome/v1/commands.proto",
    ];

    let proto_paths: Vec<PathBuf> = protos.iter().map(|p| proto_root.join(p)).collect();

    // Re-run when any proto file changes.
    for p in &proto_paths {
        println!("cargo:rerun-if-changed={}", p.display());
    }
    println!("cargo:rerun-if-changed={}", proto_root.display());

    tonic_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_protos(&proto_paths, &[proto_root])?;

    Ok(())
}
