use crate::common::http::{
    connect::{AUTHORITIES, HOST, METHOD, PATH, PROTOCOL, SCHEME},
    response::headers::Admit as _,
};
use sark_core::http::{
    field::{
        head::Name,
        metadata::{
            block::{Connect, Form, Gate, Initial as _, Kind, Outcome, Plan, Validation, Version},
            map::record::Span,
        },
    },
    uri::Authority,
};

#[test]
fn requires_nonempty_port() {
    for version in [Version::Two, Version::Three] {
        for &(value, expected) in AUTHORITIES {
            for split in 0..=value.len() {
                let (first, second) = value.split_at(split);
                let mut fields = [
                    (Name::Method, Span::from_slice(METHOD)),
                    (Name::Authority, Span::new(first, second)),
                ];
                for _ in 0..2 {
                    let mut gate = Gate::new(Kind::Initial, Connect::Disabled, version);
                    for (name, value) in fields {
                        let check = gate.accept_name(name);
                        assert_eq!(check, Validation::Valid);
                        assert_eq!(gate.accept_value(name, value), Validation::Valid);
                    }
                    let outcome = Plan::finish(&gate);
                    assert_eq!(outcome.validation(), expected);
                    assert_eq!(
                        matches!(outcome, Outcome::Initial(plan) if plan.form() == Form::Connect),
                        expected == Validation::Valid,
                    );
                    fields.reverse();
                }
            }
            if expected == Validation::Malformed {
                let outcome = Gate::new(Kind::Initial, Connect::Disabled, version).fields(&[
                    (Name::Authority, value),
                    (Name::Method, METHOD),
                    (Name::Host, HOST),
                ]);
                assert_eq!(outcome, Outcome::Rejected(Validation::Malformed));
            }
        }
    }
}

#[test]
fn preserves_other_forms() {
    for &(value, _) in AUTHORITIES {
        Authority::parse(value).expect("generic authority syntax");
        for version in [Version::Two, Version::Three] {
            let mut fields = [
                (Name::Method, METHOD),
                (Name::Authority, value),
                (Name::Scheme, SCHEME),
                (Name::Path, PATH),
                (Name::Protocol, PROTOCOL),
            ];
            for _ in 0..2 {
                let outcome = Gate::new(Kind::Initial, Connect::Enabled, version).fields(&fields);
                assert!(
                    matches!(outcome, Outcome::Initial(plan) if plan.form() == Form::ExtendedConnect)
                );
                fields.reverse();
            }
        }
    }
}
