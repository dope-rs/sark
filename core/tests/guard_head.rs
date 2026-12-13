pub mod common;

use common::requests::GUARDS;
use sark_core::{request::binding, route::guard::Head};
use sark_http::{
    h1::target,
    request::{Form, Layout, span::Span},
};

#[test]
fn guard_paths() {
    for (method, form, bytes) in GUARDS {
        let span = Span::checked(0, bytes.len()).expect("target span");
        let route = (form == Form::Extended).then_some(span);
        let layout = Layout::try_new(form, span, None, route).expect("request layout");
        let retained = binding::Head::<_>::bind(bytes, layout).expect("retained head");
        let head = Head::from_parts(
            &method,
            retained.form(),
            Some(retained.path()),
            retained.authority(),
        );

        if form != Form::Authority {
            assert_eq!(head.path(), Some(bytes));
            continue;
        }
        let target = target::Target::parse(method.as_bytes(), bytes).expect("CONNECT target");
        let parsed = Head::from_parts(
            &method,
            form,
            target.route_path(bytes),
            target.authority().and_then(|span| span.get(bytes)),
        );
        for guard in [parsed, head] {
            assert!(guard.path().is_none());
            assert!(std::ptr::eq(
                guard.authority().expect("borrowed authority"),
                bytes,
            ));
        }
    }
}
