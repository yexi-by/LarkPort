use std::env;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let proto_dir = manifest_dir.join("../../proto/core");
    let frontier_proto = proto_dir.join("frontier.proto");
    let im_core_proto = proto_dir.join("im_core.proto");

    println!("cargo:rerun-if-changed={}", frontier_proto.display());
    println!("cargo:rerun-if-changed={}", im_core_proto.display());

    let fds = protox::compile([&frontier_proto, &im_core_proto], [&proto_dir])?;
    prost_build::Config::new().compile_fds(fds)?;
    Ok(())
}
