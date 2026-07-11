fn main() {
    // Set the protoc environment variable to the vendored protoc binary.
    let protoc_path = protoc_bin_vendored::protoc_bin_path().expect("failed to find vendored protoc");
    std::env::set_var("PROTOC", protoc_path);

    // Get project directories as absolute paths to prevent prost errors if invoked from a subdirectory
    let manifest_dir = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let proto_dir = manifest_dir.join("proto");
    let proto_file = proto_dir.join("btdlib.proto");

    let mut config = prost_build::Config::new();
    config
        .compile_protos(&[proto_file], &[proto_dir])
        .unwrap_or_else(|e| panic!("prost-build failed: {:?}", e));
}
