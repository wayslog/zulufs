use std::path::PathBuf;

fn main() {
    let proto_file = PathBuf::from("proto/csi/v1/csi.proto");
    let include_dir = PathBuf::from("proto/csi/v1");
    println!("cargo:rerun-if-changed={}", proto_file.display());

    let fds = protox::compile([&proto_file], [&include_dir])
        .expect("protox failed to compile proto/csi/v1/csi.proto");

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_fds(fds)
        .expect("tonic-prost-build failed to generate CSI v1 gRPC code");
}
