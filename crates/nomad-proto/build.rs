fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_dir = "../../proto";

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &[
                format!("{proto_dir}/nomad/v1/common.proto"),
                format!("{proto_dir}/nomad/v1/agent.proto"),
                format!("{proto_dir}/nomad/v1/control.proto"),
            ],
            &[proto_dir],
        )?;

    Ok(())
}
