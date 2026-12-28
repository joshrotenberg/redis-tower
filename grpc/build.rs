//! Compiles every `.proto` under `proto/redistower/v1/`.
//!
//! The file list is discovered, not written out, so a track can add a proto
//! file without editing this script.

use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: build scripts are single-threaded, so nothing else reads the
    // environment while this runs.
    unsafe {
        std::env::set_var("PROTOC", protoc);
    }

    let mut protos: Vec<PathBuf> = std::fs::read_dir("proto/redistower/v1")?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "proto"))
        .collect();
    protos.sort();

    tonic_prost_build::configure()
        // Decode every `bytes` field as `bytes::Bytes`: keys and values are
        // then slices of the request buffer, handed to redis-tower uncopied.
        .bytes(".")
        .compile_protos(
            &protos,
            &[PathBuf::from("proto"), protoc_bin_vendored::include_path()?],
        )?;

    println!("cargo:rerun-if-changed=proto");
    Ok(())
}
