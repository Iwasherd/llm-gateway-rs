//! Generates the `llmgw.v1` gRPC types from `proto/llmgw/v1/*.proto`.
//!
//! protoc comes from `protoc-bin-vendored`, so neither CI nor the Docker build
//! needs a system protobuf compiler.

const PROTOS: [&str; 3] = [
    "proto/llmgw/v1/common.proto",
    "proto/llmgw/v1/gateway.proto",
    "proto/llmgw/v1/queue.proto",
];

/// Messages that are part of the input hash. They also derive
/// `serde::Deserialize` so the contract tests can load the fixture vectors in
/// `proto/fixtures/input-hash.json` straight into generated types.
const HASHED_MESSAGES: [&str; 7] = [
    "llmgw.v1.RequestMeta",
    "llmgw.v1.Plan",
    "llmgw.v1.QuotaLimits",
    "llmgw.v1.Stickiness",
    "llmgw.v1.PromptPart",
    "llmgw.v1.ImageRef",
    "llmgw.v1.AiInput",
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for proto in PROTOS {
        println!("cargo:rerun-if-changed={proto}");
    }
    // SAFETY: build scripts are single-threaded; nothing else reads the
    // environment concurrently.
    unsafe {
        std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?);
    }
    // The descriptor set lets a test compare the hashed fields with the
    // protos (`proto::canonical::FIELD_RULES`).
    let descriptor = std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("llmgw_v1.bin");
    let mut builder = tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .file_descriptor_set_path(descriptor);
    for message in HASHED_MESSAGES {
        builder = builder.message_attribute(
            message,
            "#[derive(serde::Deserialize)] #[serde(default, deny_unknown_fields)]",
        );
    }
    builder.compile_protos(&PROTOS, &["proto"])?;
    Ok(())
}
