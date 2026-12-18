fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "proto/rayflow/v1/rayflow.proto";
    println!("cargo:rerun-if-changed={schema}");
    connectrpc_build::Config::new()
        .files(&[schema])
        .includes(&["proto"])
        .emit_descriptor_set("rayflow.bin")
        .include_file("_connectrpc.rs")
        .compile()?;
    Ok(())
}
