use std::ptr;

use dope_test::alloc::Tracker;
use sark_client::{
    Error, Failure, Safety,
    protocol::redirect::{self, Machine, State, Target},
};
use sark_http::{method::Method, payload::response::status::Code, uri::target};

pub mod common;
use common::redirect::{
    ALIAS_FIELD, BAD_UTF8, BASE, INITIAL_TARGETS, INVALID, METHOD_CHAIN, NEXT_FIELD, PAYLOAD,
    PRESERVED_METHODS, REWRITE_STATUSES, SAME_TARGET_FIELDS, START, START_FIELD,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn rejected(request: Machine<'_>, status: Code, fields: &[u8]) -> Error {
    let failure = request
        .response(status, fields)
        .err()
        .expect("rejected redirect");
    let (cause, safety) = failure.into_parts();
    assert_eq!(safety, Safety::PossiblyCommitted);
    cause
}

#[test]
fn initial_borrow_is_free() {
    assert_eq!(
        size_of::<Machine<'static>>(),
        size_of::<State<'static>>() + size_of::<Method>() + size_of::<&'static [u8]>(),
        "transaction commitment must reuse redirect history rather than add state",
    );
    let base = target::Target::parse("https://example.test/root").expect("base");
    let path = String::from("/items//42?view=full");

    let body = b"borrowed";
    let machine = Tracker::no_alloc(|| Machine::new(5, &base, &path, Method::POST, body))
        .expect("valid redirect machine");
    assert_eq!(machine.origin_form(), path);
    assert_eq!(machine.origin_form().as_ptr(), path.as_ptr());
    assert_eq!(machine.body().map(<[u8]>::as_ptr), Some(body.as_ptr()));
    assert!(ptr::eq(machine.origin(), &base));
}

#[test]
fn fragment_is_ignored() {
    let base = target::Target::parse("https://example.test//dir/start?old=1").expect("base");

    let relative = State::new(3, &base, "next?new=2#section").expect("relative redirect");
    assert_eq!(relative.origin_form(), "//dir/next?new=2");

    let fragment = Machine::new(3, &base, "#section", Method::GET, &[]).expect("fragment");
    assert_eq!(fragment.origin_form(), "//dir/start?old=1");
    let next = fragment
        .response(Code::FOUND, b"Location: https://example.test/done\r\n")
        .expect("base authority")
        .expect("redirect");
    assert_eq!(next.origin_form(), "/done");
}

#[test]
fn noncanonical_resolves() {
    let base = target::Target::parse("https://example.test/root").expect("base");
    for (limit, location, path) in [
        (3, "/a//b/../c", "/a//c"),
        (0, "https://example.test/a//b/../c?x=1", "/a//c?x=1"),
        (0, "//example.test/a//b/../c?x=1", "/a//c?x=1"),
    ] {
        let state = State::new(limit, &base, location).expect("resolved target");
        assert_eq!(state.origin_form(), path);
    }
}

#[test]
fn rejects_erased_errors() {
    let base = target::Target::parse("https://example.test/root").expect("base");
    for (location, expected) in INVALID {
        let initial = State::new(1, &base, location)
            .err()
            .expect("invalid target");
        let request = Machine::new(1, &base, START, Method::GET, &[]).expect("request");
        let fields = format!("Location: {location}\r\n");
        for cause in [initial, rejected(request, Code::FOUND, fields.as_bytes())] {
            assert!(matches!(
                cause,
                Error::Redirect(redirect::Error::Uri(target::Error::Origin(error)))
                    if error == expected
            ));
        }
    }
}

#[test]
fn location_utf8_error() {
    let base = target::Target::parse("https://example.test/root").expect("base");
    for fields in [b"".as_slice(), BAD_UTF8] {
        let request = Machine::new(1, &base, START, Method::GET, &[]).expect("request");
        let Error::Redirect(error) = rejected(request, Code::FOUND, fields) else {
            unreachable!("redirect")
        };
        match error {
            redirect::Error::Location => assert!(fields.is_empty()),
            redirect::Error::LocationUtf8(error) => {
                assert_eq!(fields, BAD_UTF8);
                assert_eq!((error.valid_up_to(), error.error_len()), (6, Some(1)));
            }
            _ => unreachable!("location"),
        }
    }
}

#[test]
fn absolute_scheme() {
    let base = target::Target::parse(BASE).expect("base");
    let request = Machine::new(1, &base, START, Method::GET, &[]).expect("request");
    assert!(matches!(
        rejected(request, Code::FOUND, b"Location: ftp://other.test/file\r\n"),
        Error::Origin(sark_client::OriginError::UnsupportedScheme)
    ));
    assert!(matches!(
        State::new(0, &base, "http:80"),
        Err(Error::Redirect(redirect::Error::Uri(
            target::Error::Separator { .. }
        )))
    ));
    for (location, path) in [
        ("next/part:tag", "/next/part:tag"),
        ("next?value:a", "/next?value:a"),
    ] {
        let state = State::new(0, &base, location).expect("relative target");
        assert_eq!(state.origin_form(), path);
    }
}

#[test]
fn initial_revisit_is_loop() -> Result<(), Failure> {
    let base = target::Target::parse(BASE).expect("absolute target");
    for initial in INITIAL_TARGETS {
        for fields in SAME_TARGET_FIELDS {
            for (status, method) in PRESERVED_METHODS {
                let machine = Machine::new(3, &base, initial, method, PAYLOAD).expect("target");
                assert!(matches!(
                    rejected(machine, status, fields),
                    Error::Redirect(redirect::Error::Loop)
                ));
            }
        }
        for status in REWRITE_STATUSES {
            let machine =
                Machine::new(2, &base, initial, Method::POST, PAYLOAD).expect("initial request");
            let machine = machine
                .response(status, ALIAS_FIELD)?
                .expect("redirect must be followed");
            assert_eq!(machine.method(), &Method::GET);
            assert!(machine.body().is_none());
            assert_eq!(machine.origin_form(), START);
            assert_eq!(machine.safety(), Safety::PossiblyCommitted);

            assert!(matches!(
                rejected(machine, status, START_FIELD),
                Error::Redirect(redirect::Error::Loop)
            ));
        }
    }
    Ok(())
}

#[test]
fn rewrite_history_and_hops() {
    let base = target::Target::parse(BASE).expect("absolute target");
    for (limit, steps, status, fields) in [
        (5, 3, Code::SEE_OTHER, ALIAS_FIELD),
        (2, 2, Code::FOUND, START_FIELD),
    ] {
        let mut machine =
            Machine::new(limit, &base, START, Method::POST, PAYLOAD).expect("initial request");
        for (status, fields) in METHOD_CHAIN.into_iter().take(steps) {
            machine = machine
                .response(status, fields)
                .expect("admitted redirect")
                .expect("redirect must be followed");
        }
        assert!(matches!(
            (limit, rejected(machine, status, fields)),
            (5, Error::Redirect(redirect::Error::Loop))
                | (2, Error::Redirect(redirect::Error::Limit))
        ));
    }
}

#[test]
fn rejects_cross_origin() {
    let base = target::Target::parse("http://a.example/start").expect("base");
    for (initial, fields) in [
        ("/start", "Location: http://b.example/final\r\n"),
        ("/start", "Location: https://a.example/final\r\n"),
        ("/start", "Location: http://a.example:8080/final\r\n"),
        (
            "http://b.example/start",
            "Location: http://a.example/final\r\n",
        ),
    ] {
        for status in [Code::SEE_OTHER, Code::TEMPORARY_REDIRECT] {
            let machine =
                Machine::new(2, &base, initial, Method::POST, PAYLOAD).expect("redirect machine");
            assert!(matches!(
                rejected(machine, status, fields.as_bytes()),
                Error::Request(sark_client::RequestError::CrossOrigin)
            ));
        }
    }
}

#[test]
fn default_port_is_same() -> Result<(), Failure> {
    let base = target::Target::parse(BASE).expect("base");
    for fields in [
        "Location: http://EXAMPLE.test:80/start?next=1\r\n",
        "Location: http://EXAMPLE.test:00080/start?next=2\r\n",
    ] {
        let machine = Machine::new(2, &base, START, Method::GET, &[]).expect("redirect machine");
        let machine = machine
            .response(Code::FOUND, fields.as_bytes())?
            .expect("absolute redirect");
        assert!(machine.is_base());
    }
    Ok(())
}

#[test]
fn aliases_keep_origin() {
    let base = target::Target::parse("http://a.example/start").expect("base");
    let initial = "http://[::1]/start";
    let mut machine = Machine::new(3, &base, initial, Method::GET, &[]).expect("request");
    for fields in [
        "Location: http://[0:0:0:0:0:0:0:1]:80/start?next=1\r\n",
        "Location: /final\r\n",
    ] {
        machine = machine
            .response(Code::FOUND, fields.as_bytes())
            .expect("same origin")
            .expect("redirect");
        assert_eq!(machine.origin().authority(), "[::1]");
        assert!(!machine.is_base());
    }
    assert_eq!(machine.origin_form(), "/final");
    let alias = b"Location: http://[0:0:0:0:0:0:0:1]:00080/start\r\n";
    assert!(matches!(
        rejected(machine, Code::FOUND, alias),
        Error::Redirect(redirect::Error::Loop)
    ));
}

#[test]
fn absolute_tracks_origin() {
    let base = target::Target::parse("http://a.example/start").expect("base");
    for (target, same) in [
        ("http://A.example:80/final", true),
        ("http://b.example/final", false),
    ] {
        let (parsed, raw) = Tracker::usage(|| target.parse::<target::Target>());
        let parsed = parsed.expect("absolute URI");
        let (state, cost) = Tracker::usage(|| State::new(2, &base, target));
        let state = state.expect("absolute target");
        assert_eq!(state.origin(), &parsed);
        assert_eq!(state.is_base(), same);
        assert_eq!(cost, raw, "history storage starts with the first redirect");
    }
}

#[test]
fn other_status_completes() {
    let base = target::Target::parse(BASE).expect("base");
    for status in [200, 300, 304, 305, 306, 399, 404, 503] {
        let machine =
            Machine::new(2, &base, START, Method::GET, b"borrowed").expect("redirect machine");
        let status = Code::from_u16(status).expect("valid status");
        let action = Tracker::no_alloc(|| machine.response(status, BAD_UTF8));
        assert!(matches!(action, Ok(None)));
    }
}

#[test]
fn method_rewrite_contract() -> Result<(), Failure> {
    let base = target::Target::parse(BASE).expect("base");
    let custom = Method::from_bytes(b"CUSTOM-EXTENSION-METHOD").expect("extension method");
    let cases = [
        (301, Method::POST, "GET", false),
        (302, Method::POST, "GET", false),
        (301, Method::PUT, "PUT", true),
        (302, Method::HEAD, "HEAD", true),
        (303, Method::DELETE, "GET", false),
        (303, Method::GET, "GET", false),
        (303, Method::HEAD, "HEAD", true),
        (307, Method::GET, "GET", true),
        (307, Method::POST, "POST", true),
        (308, Method::PATCH, "PATCH", true),
        (307, custom, "CUSTOM-EXTENSION-METHOD", true),
    ];

    for (status, initial, expected, keeps) in cases {
        let body = if initial == Method::GET && status == 307 {
            &[][..]
        } else {
            &b"payload"[..]
        };
        let mut machine = Machine::new(3, &base, START, initial, body).expect("redirect machine");
        assert_eq!(machine.body(), Some(body));
        let status = Code::from_u16(status).expect("valid redirect status");
        for (status, fields) in [
            (status, NEXT_FIELD),
            (Code::TEMPORARY_REDIRECT, b"Location: /later\r\n"),
            (Code::PERMANENT_REDIRECT, b"Location: /final\r\n"),
        ] {
            machine = machine
                .response(status, fields)?
                .expect("redirect status must produce a follow action");
            assert_eq!(machine.method().as_str(), expected);
            assert_eq!(machine.body(), keeps.then_some(body));
        }
    }
    Ok(())
}

#[test]
fn history_marks_commitment() -> Result<(), Failure> {
    let base = target::Target::parse(BASE).expect("base");
    let initial = Machine::new(2, &base, BASE, Method::POST, PAYLOAD).expect("absolute target");
    assert_eq!(initial.safety(), Safety::BeforeSubmit);

    let followed = initial
        .response(Code::TEMPORARY_REDIRECT, NEXT_FIELD)?
        .expect("307 must be followed");
    assert_eq!(followed.safety(), Safety::PossiblyCommitted);
    assert!(matches!(
        rejected(followed, Code::TEMPORARY_REDIRECT, b""),
        Error::Redirect(redirect::Error::Location)
    ));
    Ok(())
}
