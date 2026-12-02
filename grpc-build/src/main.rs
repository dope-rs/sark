use std::{env, io, path::PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments: Vec<PathBuf> = env::args_os().skip(1).map(PathBuf::from).collect();
    let [include, output, files @ ..] = arguments.as_slice() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected PROTO_ROOT OUTPUT_DIR PROTO...",
        )
        .into());
    };
    if files.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "missing proto input").into());
    }
    let mut config = prost_build::Config::new();
    config.btree_map(["."]);
    config.skip_debug(["."]);
    config.type_attribute(".", "#[derive(Debug)]");
    config.out_dir(output).compile_protos(files, &[include])?;
    Ok(())
}
