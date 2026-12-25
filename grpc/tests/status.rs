#[test]
fn mapping() {
    use sark::{Error, Status};
    for (http, code) in [
        (400, 3),
        (401, 16),
        (403, 7),
        (404, 5),
        (405, 12),
        (406, 9),
        (408, 4),
        (409, 10),
        (412, 9),
        (413, 8),
        (415, 9),
        (416, 11),
        (422, 3),
        (429, 8),
        (431, 8),
        (451, 9),
        (499, 1),
        (501, 12),
        (502, 13),
        (503, 14),
        (504, 4),
        (500, 13),
    ] {
        let cause = Status::from_u16(http)
            .expect("HTTP status")
            .cause("private");
        let status = grpc::Status::from(cause);
        assert_eq!(status.code() as u8, code);
        assert_eq!(status.message(), "");
        assert!(status.to_string().contains("private"));
    }
    let error = Error::literal(Status::NOT_FOUND, "gone").cause("private");
    assert_eq!(grpc::Status::from(error).message(), "gone");
}

/// a refusal has the code of its status, whatever it is, and says as much as over HTTP
#[test]
fn refusals() {
    use sark::{Allow, Refusal, Verb, request::Invalid};
    let wrong = |cause| {
        use sark::request::Wrong;
        let name = "x-key";
        Refusal::Wrong(Wrong { name, cause })
    };
    for (refusal, code, says) in [
        (wrong(Invalid::Auth), 16, ""),
        (wrong(Invalid::Missing), 3, "invalid x-key"),
        (wrong(Invalid::Byte), 3, "invalid x-key"),
        (Refusal::Bad, 3, ""),
        (Refusal::Missing, 5, ""),
        (Refusal::Method(Allow::only(Verb::Get)), 12, "expected POST"),
        (Refusal::Accept, 9, ""),
        (Refusal::Slow, 4, ""),
        (Refusal::Large, 8, "message too large"),
        (Refusal::Media, 9, ""),
        (Refusal::Expect, 9, ""),
        (Refusal::Upgrade, 9, ""),
        (Refusal::Often(1), 8, "too many requests"),
        (Refusal::Head, 8, ""),
        (Refusal::Unknown, 12, ""),
        (Refusal::Busy, 14, ""),
        (Refusal::Version, 13, ""),
    ] {
        let status = grpc::Status::from(refusal);
        assert_eq!(
            (status.code() as u8, status.message()),
            (code, says),
            "{refusal:?}"
        );
    }
}

#[test]
fn trailers() {
    use sark::reply::{Headers as _, Lines, Sheet, Wire};
    let status = grpc::Status::invalid_argument("a %\r\n\0\u{7f}é~").details(vec![0, 255, 42, 7]);
    let mut out = Sheet::default();
    status.write(&mut Lines::new(Wire::One, &mut out));
    assert_eq!(
        out.text(),
        b"grpc-status: 3\r\ngrpc-message: a %25%0D%0A%00%7F%C3%A9~\r\ngrpc-status-details-bin: AP8qBw\r\n"
    );
    let mut out = Sheet::default();
    let status = grpc::Status::ok("").details(vec![1, 2]);
    status.write(&mut Lines::new(Wire::One, &mut out));
    assert_eq!(out.text(), b"grpc-status: 0\r\n");
}
