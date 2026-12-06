use sark_http::payload::response::Method;

use dope_test::alloc::Tracker;
use o3::buffer::write::CopyError;
use request::scan;
use sark_http::h1::head::{Boundary, Limit, ParseError, request, response};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn request_splits() {
    let wire = b"POST /items?q=1 HTTP/1.1\r\nHost: example.test\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\nbody";
    let head_len = wire.len() - b"body".len();
    let fields = [
        (b"Host".as_slice(), b"example.test".as_slice()),
        (b"Content-Length".as_slice(), b"4".as_slice()),
        (b"Connection".as_slice(), b"keep-alive".as_slice()),
    ];
    for split in 0..=head_len {
        let mut state = scan::State::new(wire[..split].to_vec(), Limit::DEFAULT);
        let mut seen = 0;
        let parts = 'parse: {
            for turn in 0..2 {
                if turn != 0 {
                    state.try_extend(&wire[split..]).expect("remaining head");
                }
                while let Some(field) = state.read::<()>().expect("valid fragment") {
                    assert_eq!(
                        Some((field.name(), field.value())),
                        fields.get(seen).copied(),
                        "field {seen} at split {split}"
                    );
                    seen += 1;
                }
                state = match state.finish() {
                    scan::Progress::More(state) => state,
                    scan::Progress::Complete(parts) => break 'parse Some(parts),
                };
            }
            None
        }
        .expect("complete head");
        assert_eq!(parts.wire_len().get() as usize, head_len, "split {split}");
        assert_eq!(
            parts.as_ref().line(),
            (b"POST".as_slice(), b"/items?q=1".as_slice())
        );
        assert_eq!(seen, 3, "split {split}");
    }
}

#[test]
fn response_splits() {
    let wire =
        b"HTTP/1.1 204 No Content\r\nConnection: keep-alive\r\nContent-Length: 0\r\n\r\nnext";
    let head_len = wire.len() - b"next".len();
    let fields = [
        (b"Connection".as_slice(), b"keep-alive".as_slice()),
        (b"Content-Length".as_slice(), b"0".as_slice()),
    ];
    for split in 0..=head_len {
        let mut source =
            response::State::new(wire[..split].to_vec(), Method::Other, Limit::DEFAULT);
        let mut seen = 0;
        for turn in 0..2 {
            if turn != 0 {
                source.try_extend(&wire[split..]).expect("remaining head");
            }
            let mut progress = source.progress();
            while let Some(field) = progress.read::<()>().expect("fragment") {
                assert_eq!(
                    Some((field.name(), field.value())),
                    fields.get(seen).copied(),
                    "field {seen} at split {split}"
                );
                seen += 1;
            }
            if progress.parts().is_some() {
                break;
            }
        }
        let mut progress = source.progress();
        let parts = progress.parts().expect("complete response");
        assert_eq!(parts.wire_len().get() as usize, head_len, "split {split}");
        assert_eq!(parts.status().as_u16(), 204);
        assert_eq!(seen, 2, "split {split}");
        assert!(progress.read::<()>().expect("completed parser").is_none());
        assert_eq!(
            progress.parts().expect("retained completion").wire_len(),
            parts.wire_len()
        );
    }
}

#[test]
fn request_grammar() {
    let cases = [
        (
            b"GET / HTTP/1.1\r\nHost: example.test\r\nX-abcdefghijklmnopqrstuvwxyz0123456789-ABCDEFGHIJKLMNOPQRSTUVWXYZ: 0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ\r\n\r\n".as_slice(),
            true,
        ),
        (b"GET / HTTP/1.1\r\nHost: example.test\r\n Folded: no\r\n\r\n".as_slice(), false),
        (b"GET / HTTP/1.1\r\nHost: example.test\n\n".as_slice(), false),
        (b"GET / HTTP/1.1\r\nHost: example.test\r\nX-A: a\0b\r\n\r\n".as_slice(), false),
        (b"GET / HTTP/1.1\r\nHost: example.test\r".as_slice(), false),
    ];
    for (wire, accepted) in cases {
        let mut parser = scan::State::new(wire, Limit::DEFAULT);
        let mut whole = Vec::new();
        let complete = 'parse: {
            loop {
                match parser.read_borrowed::<()>() {
                    Ok(Some(field)) => whole.push((field.name_span(), field.value_span())),
                    Ok(None) => break,
                    Err(_) => break 'parse false,
                }
            }
            matches!(parser.finish(), scan::Progress::Complete(head)
                if head.wire_len().get() as usize == wire.len())
        };
        assert_eq!(complete, accepted);
        for split in 0..=wire.len() {
            let mut state = scan::State::new(wire[..split].to_vec(), Limit::DEFAULT);
            let mut part = Vec::new();
            let split_ok = 'parse: {
                for turn in 0..2 {
                    if turn != 0 {
                        state.try_extend(&wire[split..]).expect("remaining head");
                    }
                    loop {
                        match state.read::<()>() {
                            Ok(Some(field)) => part.push((field.name_span(), field.value_span())),
                            Ok(None) => break,
                            Err(error) => {
                                assert!(!matches!(error, ParseError::Sink(())));
                                let submitted = if turn == 0 { &wire[..split] } else { wire };
                                assert_eq!(state.as_ref(), submitted);
                                break 'parse false;
                            }
                        }
                    }
                    state = match state.finish() {
                        scan::Progress::More(state) => state,
                        scan::Progress::Complete(head) => {
                            break 'parse head.wire_len().get() as usize == wire.len();
                        }
                    };
                }
                false
            };
            assert_eq!(split_ok, complete, "split {split}: {wire:?}");
            assert_eq!(part, whole, "field spans at split {split}: {wire:?}");
        }
    }
}

#[test]
fn response_borrows_owner() {
    let wire = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
    let source = wire.to_vec();
    let pointer = source[wire.len() - 5..].as_ptr();
    let mut source = response::State::new(source, Method::Other, Limit::DEFAULT);
    let mut progress = source.progress();
    let field = progress.read::<()>().expect("field").expect("length");
    assert_eq!(
        (field.name(), field.value()),
        (b"Content-Length".as_slice(), b"0".as_slice())
    );
    let value = field.value();
    assert!(progress.read::<()>().expect("ending").is_none());
    assert_eq!(value, b"0");
    assert_eq!(value.as_ptr(), pointer);
    assert_eq!(source.as_ref(), wire);
}

#[test]
fn start_line_limit() {
    let wire = b"GET /\r";
    let limit = Limit::DEFAULT.with_bytes(5);
    assert!(matches!(
        request::Parts::scan(wire, limit),
        Err(ParseError::Boundary(Boundary::TooLarge {
            actual: 7,
            limit: 5
        }))
    ));
    let mut state = scan::State::new(wire[..5].to_vec(), limit);
    assert!(state.read::<()>().expect("partial line").is_none());
    state.try_extend(&wire[5..]).expect("remaining line");
    assert!(matches!(
        state.read::<()>(),
        Err(ParseError::Boundary(Boundary::TooLarge {
            actual: 7,
            limit: 5
        }))
    ));
    assert_eq!(state.as_ref(), wire);
}

#[test]
fn resumed_line_bounds_head() {
    let wire = b"GET / HTTP/1.1\r\nHost: x\r\n\r\npayload beyond the head limit";
    let limit = Limit::DEFAULT.with_bytes(27);
    let mut state = scan::State::new(wire[..15].to_vec(), limit);
    assert!(state.read::<()>().expect("partial line").is_none());
    state.try_extend(&wire[15..]).expect("remaining head");
    let mut fields = 0;
    while let Some(field) = state.read::<()>().expect("head inside limit") {
        assert_eq!(
            (field.name(), field.value()),
            (b"Host".as_slice(), b"x".as_slice())
        );
        fields += 1;
    }
    let scan::Progress::Complete(parts) = state.finish() else {
        panic!("complete bounded head");
    };
    assert_eq!(parts.wire_len().get(), 27);
    assert_eq!(parts.as_ref().line(), (b"GET".as_slice(), b"/".as_slice()));
    assert_eq!(fields, 1);
}

#[test]
fn copy_preserves_progress() {
    let prefix = b"GET / HTTP/1.1\r\nHost: example.test\r\n";
    let mut state = scan::State::new(prefix.as_slice(), Limit::DEFAULT);
    let mut fields = 0;
    while state.read::<()>().expect("prefix").is_some() {
        fields += 1;
    }
    assert_eq!(fields, 1);
    let target = Vec::with_capacity(128);
    let (result, activity) = Tracker::measure(|| state.try_copy(target));
    assert_eq!(activity, [0; 4]);
    let mut state = result.expect("empty target accepts exact prefix");
    assert_eq!(state.as_ref(), prefix);
    state
        .try_extend(b"Connection: close\r\n\r\n")
        .expect("remaining head");
    while let Some(field) = state.read::<()>().expect("copied head") {
        assert_eq!(field.name(), b"Connection");
        fields += 1;
    }
    let scan::Progress::Complete(parts) = state.finish() else {
        panic!("complete copied head");
    };
    assert_eq!(parts.as_ref().line(), (b"GET".as_slice(), b"/".as_slice()));
    let end = parts.wire_len();
    let route = parts.into_route();
    assert_eq!(route.as_ref().method(), "GET");
    assert_eq!(route.as_ref().target(), "/");
    let source = route.into_source();
    assert_eq!(source.len(), end.get() as usize);
    assert_eq!(fields, 2);
}

#[test]
fn copy_rejects_prefix() {
    let source = b"GET / HTTP/1.1\r\nHost: example.test\r\n";
    let state = scan::State::new(source.as_slice(), Limit::DEFAULT);
    let target = vec![b'x'];
    let (result, activity) = Tracker::measure(|| state.try_copy(target));
    assert_eq!(activity, [0; 4]);
    let (target, cause) = result
        .err()
        .expect("nonempty destination rejects relocation");
    assert_eq!(state.as_ref(), source);
    assert_eq!(target, b"x");
    assert!(matches!(cause, CopyError::Prefix(len) if len.get() == 1));
    let mut state = state
        .try_copy(Vec::with_capacity(128))
        .expect("retained parser can retry with an empty owner");
    state
        .try_extend(b"\r\n")
        .expect("complete the original head");
    while state.read::<()>().expect("retained head").is_some() {}
    assert!(matches!(state.finish(), scan::Progress::Complete(_)));
}

#[test]
fn copy_rejects_capacity() {
    use o3::buffer::storage::inline;
    let prefix = b"GET / HTTP/1.1\r\nHost: example.test\r\n";
    let state = scan::State::new(prefix.as_slice(), Limit::DEFAULT);
    let target = inline::Bytes::<4>::new();
    let (result, activity) = Tracker::measure(|| state.try_copy(target));
    assert_eq!(activity, [0; 4]);
    let (target, cause) = result.err().expect("the prefix exceeds the destination");
    let CopyError::Write(cause) = cause else {
        panic!("the empty destination fails only its write admission");
    };
    let (required, room) = cause.into_parts();
    assert_eq!(required.get(), prefix.len());
    assert_eq!(room, 4);
    assert_eq!(state.as_ref(), prefix);
    assert!(target.is_empty());
}
