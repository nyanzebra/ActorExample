fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out_dir = std::path::PathBuf::from(std::env::var("OUT_DIR")?);

    tonic_prost_build::configure()
        .out_dir(&out_dir)
        .file_descriptor_set_path(out_dir.join("theatre.bin"))
        .compile_protos(&["proto/service.proto"], &["proto"])?;

    Ok(())
}
