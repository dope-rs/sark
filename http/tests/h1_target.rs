pub mod common;

use common::framing::Framing;
use sark_http::{
    field::head,
    h1::{
        field::expect,
        framing,
        head::{Semantic, line::Version, request::Fields},
        target,
    },
    request,
    request::span,
    uri,
    uri::path,
};

#[test]
fn host_validation() {
    for value in [
        b"example.com".as_slice(),
        b"example.com:443",
        b"[2001:db8::1]",
        b"[2001:db8::1]:8443",
        b"[v1.fe80::a]",
        b"xn--bcher-kva.example",
        b"name%2Eexample",
    ] {
        assert!(
            target::Host::parse(value) == Ok(target::Host::Authority),
            "{value:?}"
        );
    }
    assert!(target::Host::parse(b"\t ") == Ok(target::Host::Empty));
    for (value, cause) in [
        (b"user@example.com".as_slice(), uri::Error::InvalidHost),
        (b"example.com/path", uri::Error::InvalidHost),
        (b"example.com:bad", uri::Error::InvalidPort),
        (b"example.com:bad:", uri::Error::InvalidHost),
        (b"[::1]:bad:", uri::Error::InvalidPort),
        (b"2001:db8::1", uri::Error::InvalidHost),
        (b"[not-ipv6]", uri::Error::InvalidHost),
        (b"bad%2", uri::Error::InvalidHost),
        (b"bad host", uri::Error::InvalidHost),
    ] {
        assert!(target::Host::parse(value) == Err(cause), "{value:?}");
    }
}

#[test]
fn request_authority() {
    use target::Form::{Absolute, Asterisk, Authority, Origin};
    use target::HostError;
    use target::Policy::{AllowEmpty, Require};
    use target::Source::{Empty, Host, Target};

    let host = (b"Host".as_slice(), b"example.com".as_slice());
    let auth = Fields::from_headers(&[host]).expect("Host");
    let empty = Fields::from_headers(&[(b"Host", b"")]).expect("empty Host");
    let version = Version::Eleven;
    let port = HostError::Authority(uri::Error::InvalidPort);
    let invalid = HostError::Authority(uri::Error::InvalidHost);
    for (headers, cause) in [
        (
            &[host, (b"Host", b"other.example")][..],
            HostError::Duplicate,
        ),
        (&[host, (b"Host", b"x:bad")], port),
        (&[(b"Host".as_slice(), b"user@origin".as_slice())], invalid),
        (&[(b"Host".as_slice(), b"origin:http".as_slice())], port),
    ] {
        assert_eq!(
            Fields::from_headers(headers).err(),
            Some(head::Error::Host(cause))
        );
    }
    for (request, method, uri, form, source) in [
        (auth, "GET", "/items", Origin, Host),
        (auth, "GET", "/ok?nested=/x?y", Origin, Host),
        (
            empty,
            "GET",
            "https://origin.example/items",
            Absolute,
            Target,
        ),
        (
            empty,
            "GET",
            "https://origin.example/items?q=1",
            Absolute,
            Target,
        ),
        (auth, "CONNECT", "origin.example:443", Authority, Target),
        (auth, "OPTIONS", "*", Asterisk, Host),
    ] {
        let admit = request
            .admit(method.as_bytes(), uri.as_bytes())
            .expect("request");
        assert!(admit.target().form() == form, "{method} {uri}");
        assert!(admit.authority() == source, "{method} {uri}");
        assert_eq!(admit.body(), framing::RequestBody::Empty);
    }
    let root = target::Target::parse(b"GET", b"/").expect("root");
    assert!(matches!(
        empty.admit_target(root, version, AllowEmpty),
        Ok(admit) if admit.authority() == Empty
    ));
    for (fields, policy, cause) in [
        (Fields::default(), AllowEmpty, target::Error::MissingHost),
        (Fields::default(), Require, target::Error::MissingHost),
        (empty, Require, target::Error::EmptyAuthority),
    ] {
        assert_eq!(
            fields.admit_target(root, version, policy).err(),
            Some(Semantic::Admission(framing::RequestError::Authority(cause)))
        );
    }
    assert_eq!(
        auth.admit(b"GET", b"*").err(),
        Some(Semantic::Authority(target::Error::InvalidTarget))
    );
}

#[test]
fn target_projection() {
    use target::Form::{Absolute, Authority, Origin};

    let host = b"origin.example".as_slice();
    let connect = b"origin.example:443".as_slice();
    let path = Some(b"/items/42".as_slice());
    let query = Some(b"q=rust".as_slice());
    let root = b"http://origin.example?ready=yes".as_slice();
    for (method, raw, form, route, auth, suffix) in [
        (
            b"GET".as_slice(),
            b"/items/42?q=rust".as_slice(),
            Origin,
            path,
            None,
            query,
        ),
        (
            b"GET",
            b"https://origin.example/items/42?q=rust",
            Absolute,
            path,
            Some(host),
            query,
        ),
        (
            b"GET",
            root,
            Absolute,
            Some(b"/"),
            Some(host),
            Some(b"ready=yes"),
        ),
        (b"GET", b"urn:example", Absolute, None, None, None),
        (
            b"CONNECT",
            connect,
            Authority,
            Some(b"*"),
            Some(connect),
            None,
        ),
    ] {
        let plan = target::Target::parse(method, raw).expect("valid target");
        assert!(plan.form() == form);
        assert_eq!(plan.route_path(raw), route);
        assert_eq!(
            plan.authority().map(|s| s.get(raw).expect("authority")),
            auth
        );
        assert_eq!(
            plan.query_span().map(|s| s.get(raw).expect("query")),
            suffix
        );
        if raw == root {
            assert!(plan.path_span().is_empty());
            let shifted = plan.shifted(17).expect("shifted root");
            assert_eq!(
                shifted.authority(),
                Some(span::Span::checked(24, 14).expect("host"))
            );
        }
    }
}

#[test]
fn target_failures() {
    use target::Error::{Authority, InvalidTarget, Path};
    use target::Operation::{AuthorityShift, PathShift, QueryShift};

    let escape = Path(path::Error::Escape {
        at: 1,
        first: Some(b'z'),
        second: Some(b'z'),
    });
    for (method, raw, cause) in [
        (b"".as_slice(), b"/%zz".as_slice(), InvalidTarget),
        (b"BAD METHOD", b"/%zz", InvalidTarget),
        (b"G\xffT", b"/%zz", InvalidTarget),
        (b"GET", b"/%zz", escape),
        (b"CONNECT", b"origin.example", InvalidTarget),
        (b"CONNECT", b"origin.example:", InvalidTarget),
        (b"GET", b"*", InvalidTarget),
        (
            b"GET",
            b"https://bad host/items",
            Authority(uri::Error::InvalidHost),
        ),
        (
            b"GET",
            b"https://example.com:bad/items",
            Authority(uri::Error::InvalidPort),
        ),
    ] {
        assert_eq!(target::Target::parse(method, raw).err(), Some(cause));
    }

    let get = target::Target::parse(b"GET", b"/x?q").expect("origin");
    let connect = target::Target::parse(b"CONNECT", b"origin.example:443").expect("authority");
    let max = u32::MAX as usize;
    for (plan, base, op, start, len) in [
        (get, max, PathShift, 0, 2),
        (get, max - 2, QueryShift, 3, 1),
        (connect, max - 1, AuthorityShift, 0, 18),
    ] {
        let cause = span::Error::Shift { start, len, base };
        assert_eq!(
            plan.shifted(base).err(),
            Some(target::Error::Span(op, cause))
        );
    }
}

#[test]
fn request_admission() {
    let target = target::Target::parse(b"POST", b"/items").expect("path");
    let admit = Fields::from_headers(&[
        (b"Host", b"origin.example"),
        (b"Content-Length", b"7"),
        (b"Expect", b"100-continue"),
    ])
    .expect("request fields")
    .admit_target(target, Version::Eleven, target::Policy::Require)
    .expect("request admission");
    assert!(admit.target() == target);
    assert!(admit.authority() == target::Source::Host);
    assert_eq!(
        admit.body(),
        framing::RequestBody::Fixed(core::num::NonZero::new(7).expect("positive"))
    );
    assert!(admit.expectation() == expect::Decision::Continue);

    let start = 1usize << (u32::BITS - 3);
    let range = span::Span::checked(start, 0).expect("target range");
    let host = span::Span::checked(0, 14).expect("host range");
    assert!(
        admit.layout(range, Some(host)) == Err(target::Error::Layout(request::Error::OutOfBounds))
    );
}

#[test]
fn layout_projection() {
    let owner = b"/items/42?q=rustorigin.example";
    let len = b"/items/42?q=rust".len();
    let admit = Fields::from_headers(&[(b"Host", b"origin.example")])
        .expect("Host")
        .admit(b"GET", &owner[..len])
        .expect("path");
    let layout = admit
        .layout(
            span::Span::checked(0, len).expect("target range"),
            Some(span::Span::checked(len, 14).expect("host range")),
        )
        .expect("layout");
    let route = layout.route().expect("origin route span");
    assert_eq!(route.get(owner), Some(&b"/items/42"[..]));
    assert_eq!(
        owner.get(route.end() + 1..layout.target().end()),
        Some(&b"q=rust"[..])
    );
    assert_eq!(
        layout.authority().and_then(|span| span.get(owner)),
        Some(&b"origin.example"[..])
    );

    let root = b"http://origin.example?ready=yes";
    let empty = Fields::from_headers(&[(b"Host", b"")]).expect("empty Host");
    let layout = empty
        .admit(b"GET", root)
        .expect("target authority")
        .layout(
            span::Span::checked(0, root.len()).expect("target range"),
            None,
        )
        .expect("layout");
    assert_eq!(layout.target().get(root), Some(root.as_slice()));
    assert!((layout.target().form()) == (request::Form::Root));
    let route = layout.route().expect("root route span");
    assert!(route.is_empty());
    assert_eq!(
        root.get(route.start() + 1..layout.target().end()),
        Some(&b"ready=yes"[..])
    );
    assert_eq!(
        layout.authority().and_then(|span| span.get(root)),
        Some(&b"origin.example"[..])
    );

    let connect = b"origin.example:443";
    let layout = empty
        .admit(b"CONNECT", connect)
        .expect("target authority")
        .layout(
            span::Span::checked(0, connect.len()).expect("target range"),
            None,
        )
        .expect("layout");
    assert!((layout.target().form()) == (request::Form::Authority));
    assert!(layout.route().is_none());
    assert_eq!(
        layout.authority().and_then(|span| span.get(connect)),
        Some(&connect[..])
    );
}
