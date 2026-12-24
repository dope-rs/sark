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

#[test]
fn bindings() {
    use dope_test::Dir;
    use std::fs::{create_dir_all, read_to_string, write};
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "bindings");
    let proto = dir.join("orders.proto");
    write(&proto, PROTO).expect("proto");
    let some = dir.join("google/protobuf");
    create_dir_all(&some).expect("directory");
    write(some.join("some.proto"), SOME).expect("proto");
    sark_grpc_build::compile_protos(&proto).expect("bindings");
    let above = read_to_string(dir.join("shop.rs")).expect("package");
    assert_eq!(above, "pub mod v1;\n");
    let text = read_to_string(dir.join("shop/v1.rs")).expect("module");
    let text: String = text.split_whitespace().collect();
    for line in [
        "pubstructOrders;",
        r#"GET_ORDER:::sark_grpc::Method<Key,Order,::sark_grpc::Known,::sark_grpc::Known,>=::sark_grpc::Method::new("/shop.v1.Orders/GetOrder""#,
        "FOLLOW:::sark_grpc::Method<Key,::sark_grpc::Streaming<Order>,::sark_grpc::Known,::sark_grpc::Any,>",
        "LOAD:::sark_grpc::Method<::sark_grpc::Streaming<Order>,Key,::sark_grpc::Any,::sark_grpc::Known,>",
        "SINCE:::sark_grpc::Method<::prost_types::Timestamp,Order,::sark_grpc::Any,::sark_grpc::Known,>",
        "#[derive(::sark_grpc::Front)]",
        "pubname:::prost::alloc::string::String",
    ] {
        assert!(text.contains(line), "{line}: {text}");
    }
}

#[test]
fn missing() {
    let error = sark_grpc_build::compile_protos("missing.proto").err();
    let error = error.expect("no such file");
    assert!(error.to_string().contains("missing.proto"), "{error}");
}
