//! what a build script needs to serve the `.proto` files of a crate with `sark-grpc`

use std::{io, path};

/// writes the package `shop.v1` into `shop.rs` and `shop/v1.rs` beside its file; all that it imports lies there too
///
/// ```no_run
/// // build.rs, and `mod shop;` in src/main.rs
/// fn main() -> std::io::Result<()> {
///     sark_grpc_build::compile_protos("src/shop.proto")
/// }
/// ```
pub fn compile_protos(proto: impl AsRef<path::Path>) -> io::Result<()> {
    use proc_macro_crate::{FoundCrate, crate_name};
    use prost_build::{Config, Module};
    use std::{collections::BTreeMap, io::Error};
    let home = match crate_name("sark-grpc").map_err(Error::other)? {
        FoundCrate::Name(name) => Home(format!("::{name}")),
        FoundCrate::Itself => Home("crate".into()),
    };
    let front = format!("#[derive({}::Front)]", home.0);
    let proto = proto.as_ref();
    let root = match proto.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => path::Path::new("."),
    };
    let mut config = Config::new();
    config
        .btree_map(["."])
        .message_attribute(".", front)
        .service_generator(Box::new(home));
    let files = config.load_fds(&[proto], &[root])?.file.into_iter();
    let files = files.map(|file| {
        let path = root.join(file.name());
        if path.exists() {
            println!("cargo::rerun-if-changed={}", path.display());
        }
        (Module::from_protobuf_package_name(file.package()), file)
    });
    let mut texts = BTreeMap::<Vec<String>, String>::new();
    for (module, text) in config.generate(files.collect())? {
        let mut parts: Vec<String> = module.parts().map(str::to_owned).collect();
        if parts.is_empty() {
            use std::io::ErrorKind;
            let name = proto.file_stem().and_then(|name| name.to_str());
            parts.push(name.ok_or(ErrorKind::InvalidInput)?.to_owned());
        }
        for at in 1..parts.len() {
            let line = format!("pub mod {};\n", parts[at]);
            let above = texts.entry(parts[..at].to_vec()).or_default();
            if !above.contains(&line) {
                above.insert_str(0, &line);
            }
        }
        texts.entry(parts).or_default().push_str(&text);
    }
    for (parts, text) in texts {
        use std::fs::{read, write};
        let mut file = root.to_path_buf();
        file.extend(&parts);
        file.set_extension("rs");
        if read(&file).is_ok_and(|old| old == text.as_bytes()) {
            continue;
        }
        if let Some(dir) = file.parent() {
            use std::fs::create_dir_all;
            create_dir_all(dir)?;
        }
        write(file, text)?;
    }
    Ok(())
}

/// the path by which the crate that builds knows `sark-grpc`
struct Home(String);

impl prost_build::ServiceGenerator for Home {
    fn generate(&mut self, service: prost_build::Service, out: &mut String) {
        let name = service.name.as_str();
        out.extend(["pub struct ", name, ";\nimpl ", name, " {\n"]);
        for method in service.methods {
            let mut id = method.name;
            if id.starts_with("r#") {
                id.drain(..2);
            }
            id.make_ascii_uppercase();
            out.extend(["pub const ", &id, ": ", &self.0, "::Method<"]);
            let sides = [
                (
                    method.input_type,
                    method.input_proto_type,
                    method.client_streaming,
                ),
                (
                    method.output_type,
                    method.output_proto_type,
                    method.server_streaming,
                ),
            ];
            for (ty, _, is_flow) in &sides {
                if *is_flow {
                    out.extend([&self.0, "::Streaming<", ty, ">"]);
                } else {
                    out.push_str(ty);
                }
                out.push(',');
            }
            for (_, proto, is_flow) in &sides {
                let is_known = !is_flow && !proto.starts_with(".google.protobuf.");
                out.push_str(&self.0);
                out.push_str(if is_known { "::Known," } else { "::Any," });
            }
            out.extend(["> = ", &self.0, "::Method::new(\"/"]);
            if !service.package.is_empty() {
                out.extend([service.package.as_str(), "."]);
            }
            out.extend([
                service.proto_name.as_str(),
                "/",
                &method.proto_name,
                "\");\n",
            ]);
        }
        out.push_str("}\n");
    }
}
