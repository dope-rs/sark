pub mod common;

use std::{num::NonZero, str};

use common::{
    decode::INVALID,
    nested::Node,
    values::{ESCAPED_TEXT, INVALID_PLAIN, INVALID_RAW, INVALID_TEXT, RAW_TEXT},
};
use dope_test::alloc::Tracker;
use o3::buffer::write;
use sark_json::{Plain, PlainError, Raw, Text, writing::Write as _};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn text_rejects_with_owner() {
    let owner = INVALID_TEXT.to_vec();
    let ptr = owner.as_ptr();
    let Err(rejected) = Text::try_new(owner) else {
        panic!("invalid UTF-8");
    };
    let (owner, error) = rejected.into_parts();
    assert_eq!(error.valid_up_to(), 0);
    assert_eq!((owner.as_ptr(), owner.as_slice()), (ptr, INVALID_TEXT));
}

#[test]
fn plain_rejects_with_owner() {
    let owner = INVALID_PLAIN.to_vec();
    let ptr = owner.as_ptr();
    let Err(rejected) = Plain::try_new(owner) else {
        panic!("escape required");
    };
    let (owner, error) = rejected.into_parts();
    assert_eq!(
        error,
        PlainError::Escape {
            index: 1,
            byte: b'"'
        }
    );
    assert_eq!((owner.as_ptr(), owner.as_slice()), (ptr, INVALID_PLAIN));
}

#[test]
fn raw_rejects_with_owner() {
    let owner = INVALID_RAW.to_vec();
    let ptr = owner.as_ptr();
    let Err(rejected) = Raw::try_new(owner) else {
        panic!("invalid grammar");
    };
    let (owner, error) = rejected.into_parts();
    assert!(matches!(error, sark_json::Error::Invalid));
    assert_eq!((owner.as_ptr(), owner.as_slice()), (ptr, INVALID_RAW));
}

#[test]
fn raw_from_text() {
    for input in [RAW_TEXT, r#""é한\uD83D\uDE00""#] {
        let original = (input.as_ptr(), input.as_bytes());
        let (raw, usage) =
            Tracker::usage(|| Raw::try_from(Text::from(input)).expect("raw grammar"));
        assert_eq!(usage, (0, 0));
        assert_eq!((raw.as_ptr(), raw.as_slice()), original);
    }

    for input in INVALID
        .iter()
        .copied()
        .chain(["é".as_bytes(), b"null true"])
    {
        let (owner, error) = match str::from_utf8(input) {
            Ok(text) => {
                let Err(rejected) = Raw::try_from(Text::from(text)) else {
                    panic!("invalid grammar");
                };
                let (owner, error) = rejected.into_parts();
                (owner.into_inner(), error)
            }
            Err(_) => {
                let Err(rejected) = Raw::try_new(input) else {
                    panic!("invalid UTF-8");
                };
                rejected.into_parts()
            }
        };
        assert!(matches!(error, sark_json::Error::Invalid));
        assert_eq!((owner.as_ptr(), owner), (input.as_ptr(), input));
    }

    let text = Text::from(Node::json(NonZero::new(65).expect("depth"), ""));
    let original = (text.as_ptr(), text.len());
    let Err(rejected) = Raw::try_from(text) else {
        panic!("depth limit");
    };
    let (text, error) = rejected.into_parts();
    assert!(matches!(error, sark_json::Error::Depth));
    assert_eq!((text.as_ptr(), text.len()), original);
}

#[test]
fn admitted_writes_no_alloc() {
    let value = Text::try_new(INVALID_PLAIN)
        .map_err(|error| error.discard())
        .expect("UTF-8");
    let mut output = [0; ESCAPED_TEXT.len()];
    let mut sink = write::raw::Slice::new(&mut output);
    let (complete, usage) = Tracker::usage(|| sink.put_str(&value).is_ok());
    assert!(complete);
    assert_eq!(usage, (0, 0));
    assert_eq!(output.as_slice(), ESCAPED_TEXT);
}
