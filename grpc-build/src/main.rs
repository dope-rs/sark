use std::{io, path::PathBuf};

use clap::{
    Arg, ArgAction, Command,
    builder::{OsStringValueParser, TypedValueParser},
};

fn path(name: impl Into<clap::Id>) -> Arg {
    Arg::new(name)
        .value_parser(OsStringValueParser::new().map(PathBuf::from))
        .allow_hyphen_values(true)
        .required(true)
}

fn main() -> io::Result<()> {
    let mut input = Command::new("sark-grpc-build")
        .args([
            path("PROTO_ROOT"),
            path("OUTPUT_DIR"),
            path("PROTO").num_args(1..).action(ArgAction::Append),
        ])
        .get_matches();
    let (Some(root), Some(output), Some(files)) = (
        input.remove_one::<PathBuf>("PROTO_ROOT"),
        input.remove_one::<PathBuf>("OUTPUT_DIR"),
        input.remove_many::<PathBuf>("PROTO"),
    ) else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    let mut config = prost_build::Config::new();
    config.btree_map(["."]);
    config.skip_debug(["."]);
    config.type_attribute(".", "#[derive(Debug)]");
    config
        .out_dir(output)
        .compile_protos(&files.collect::<Vec<_>>(), &[root])
}
