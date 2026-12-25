//! what a build script needs to serve the `.proto` files of a crate with `sark-grpc`

use std::{collections, io, path};

/// writes the package `shop.v1` as `v1` in `shop.rs` of `OUT_DIR`; what its file imports lies beside that
///
/// ```no_run
/// // build.rs; src/shop.rs is one line: include!(concat!(env!("OUT_DIR"), "/shop.rs"));
/// fn main() -> std::io::Result<()> {
///     sark_grpc_build::compile_protos("src/shop.proto")
/// }
/// ```
pub fn compile_protos(proto: impl AsRef<path::Path>) -> io::Result<()> {
    use proc_macro_crate::{FoundCrate, crate_name};
    use prost_build::{Config, Module};
    use protox::compile;
    use std::{env::var_os, io::Error};
    let out =
        var_os("OUT_DIR").ok_or_else(|| Error::other("only a build script has an OUT_DIR"))?;
    let home = match crate_name("sark-grpc").map_err(Error::other)? {
        // who gives it no name of his own knows it by that of its library
        FoundCrate::Name(name) if name == "sark_grpc" => Home("::grpc".into()),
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
    let files = compile([proto], [root]).map_err(Error::other)?;
    let files = files.file.into_iter().map(|file| {
        let path = root.join(file.name());
        if path.exists() {
            println!("cargo::rerun-if-changed={}", path.display());
        }
        (Module::from_protobuf_package_name(file.package()), file)
    });
    let mut all = Pack::default();
    for (module, text) in config.generate(files.collect())? {
        let mut parts: Vec<String> = module.parts().map(str::to_owned).collect();
        if parts.is_empty() {
            use std::io::ErrorKind;
            let name = proto.file_stem().and_then(|name| name.to_str());
            parts.push(name.ok_or(ErrorKind::InvalidInput)?.to_owned());
        }
        let pack = parts.into_iter().fold(&mut all, Pack::inner);
        pack.text.push_str(&text);
    }
    for (name, pack) in all.inner {
        use std::fs::write;
        let mut text = String::new();
        pack.write(&mut text);
        write(path::Path::new(&out).join(name + ".rs"), text)?;
    }
    Ok(())
}

/// a package and those that lie in it; a file that is included can name no other one
#[derive(Default)]
struct Pack {
    text: String,
    inner: collections::BTreeMap<String, Self>,
}

impl Pack {
    fn inner(&mut self, name: String) -> &mut Self {
        self.inner.entry(name).or_default()
    }

    fn write(&self, out: &mut String) {
        out.push_str(&self.text);
        for (name, pack) in &self.inner {
            out.extend(["pub mod ", name, " {\n"]);
            pack.write(out);
            out.push_str("}\n");
        }
    }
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
