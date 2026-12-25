const PROTO: &str = r#"
syntax = "proto3";
package shop.v1;
import "google/protobuf/some.proto";
service Orders {
  rpc GetOrder (Key) returns (Order);
  rpc Follow (Key) returns (stream Order);
  rpc Load (stream Order) returns (Key);
  rpc Since (google.protobuf.Timestamp) returns (Order);
}
message Key { int64 id = 1; }
message Order { int64 id = 1; string name = 2; }
"#;

/// a type of another crate, by its well-known name
const SOME: &str = r#"
syntax = "proto3";
package google.protobuf;
message Timestamp { int64 seconds = 1; }
"#;

/// what a build script does, in a process that has its `OUT_DIR`
#[test]
#[ignore = "`bindings` runs it"]
fn script() {
    use std::env::var;
    sark_grpc_build::compile_protos(var("PROTO").expect("a file")).expect("bindings");
}

#[test]
fn bindings() {
    use dope_test::Dir;
    use std::{
        env::current_exe,
        fs::{create_dir_all, read_to_string, write},
        process::Command,
    };
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "bindings");
    let proto = dir.join("orders.proto");
    write(&proto, PROTO).expect("proto");
    let some = dir.join("google/protobuf");
    create_dir_all(&some).expect("directory");
    write(some.join("some.proto"), SOME).expect("proto");
    let out = dir.join("out");
    create_dir_all(&out).expect("directory");
    let done = Command::new(current_exe().expect("this program"))
        .args(["--exact", "script", "--ignored", "--nocapture"])
        .env("OUT_DIR", &out)
        .env("PROTO", &proto)
        .output();
    let done = done.expect("a process");
    let said = String::from_utf8_lossy(&done.stdout);
    assert!(done.status.success(), "{said}");
    let told = format!("cargo::rerun-if-changed={}", proto.display());
    assert!(said.contains(&told), "{said}");
    let text = read_to_string(out.join("shop.rs")).expect("package");
    let text: String = text.split_whitespace().collect();
    let text = text.replace(",>", ">");
    assert!(
        text.starts_with("pubmodv1{") && text.ends_with('}'),
        "{text}"
    );
    for line in [
        "pubstructOrders;",
        r#"GET_ORDER:::grpc::Method<Key,Order,::grpc::Known,::grpc::Known>=::grpc::Method::new("/shop.v1.Orders/GetOrder""#,
        "FOLLOW:::grpc::Method<Key,::grpc::Streaming<Order>,::grpc::Known,::grpc::Any>",
        "LOAD:::grpc::Method<::grpc::Streaming<Order>,Key,::grpc::Any,::grpc::Known>",
        "SINCE:::grpc::Method<::prost_types::Timestamp,Order,::grpc::Any,::grpc::Known>",
        "#[derive(::grpc::Front)]",
        "pubname:::prost::alloc::string::String",
    ] {
        assert!(text.contains(line), "{line}: {text}");
    }
}

#[test]
fn missing() {
    let error = sark_grpc_build::compile_protos("missing.proto").err();
    let error = error.expect("no build script");
    assert!(error.to_string().contains("OUT_DIR"), "{error}");
}
