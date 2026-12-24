#[test]
fn mapping() {
    use sark::{Error, Status};
    for (http, code) in [
        (400, 3),
        (401, 16),
        (403, 7),
        (404, 5),
        (409, 10),
        (412, 9),
        (416, 11),
        (429, 8),
        (499, 1),
        (501, 12),
        (503, 14),
        (504, 4),
        (500, 13),
    ] {
        let cause = Status::from_u16(http)
            .expect("HTTP status")
            .cause("private");
        let status = sark_grpc::Status::from(cause);
        assert_eq!(status.code() as u8, code);
        assert_eq!(status.message(), "");
        assert!(status.to_string().contains("private"));
    }
    let error = Error::literal(Status::NOT_FOUND, "gone").cause("private");
    assert_eq!(sark_grpc::Status::from(error).message(), "gone");
}

#[test]
fn trailers() {
    use sark::reply::{Headers as _, Lines, Sheet, Wire};
    let status =
        sark_grpc::Status::invalid_argument("a %\r\n\0\u{7f}é~").details(vec![0, 255, 42, 7]);
    let mut out = Sheet::default();
    status.write(&mut Lines::new(Wire::One, &mut out));
    assert_eq!(
        out.text(),
        b"grpc-status: 3\r\ngrpc-message: a %25%0D%0A%00%7F%C3%A9~\r\ngrpc-status-details-bin: AP8qBw\r\n"
    );
    let mut out = Sheet::default();
    let status = sark_grpc::Status::ok("").details(vec![1, 2]);
    status.write(&mut Lines::new(Wire::One, &mut out));
    assert_eq!(out.text(), b"grpc-status: 0\r\n");
}
