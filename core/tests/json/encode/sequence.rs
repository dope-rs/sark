use crate::common::json::sequence::{Borrowed, Containers, Document, Row, Rows, Slice};
use o3::buffer::write;
use sark_core::json::writing::{EncodeError, TryEncode};

#[test]
fn encodes_owner_views() -> Result<(), &'static str> {
    let name = String::from("borrowed\"name");
    let names = [Row::from(name.as_str())];
    let value = Document::<Rows<'_>> {
        rows: Rows::new(&names, &names),
    };
    assert_eq!(
        value.try_encode().expect("borrowed owner views"),
        br#"{"rows":[{"name":"borrowed\"name"}]}"#,
    );
    const HEAD: &[u8] = br#"{"rows":"#;
    let mut bytes = [0; HEAD.len()];
    let mut out = write::raw::Slice::new(&mut bytes);
    let Err(error) = value.try_write(&mut out) else {
        return Err("array opener");
    };
    let (added, room) = error.into_parts();
    assert_eq!((added.get(), room), (1, 0));
    assert_eq!(out.as_ref(), HEAD);
    Ok(())
}

#[test]
fn borrowed_containers() {
    let name = String::from("a");
    let row = Row::from(name.as_str());
    let vector = vec![row];
    let value = Containers {
        array: [row],
        vector: vec![row],
        borrowed: &vector,
    };
    assert_eq!(
        value.try_encode().expect("reference items"),
        br#"{"array":[{"name":"a"}],"vector":[{"name":"a"}],"borrowed":[{"name":"a"}]}"#,
    );
    assert_eq!(
        Slice { rows: &vector }.try_encode().expect("generic slice"),
        br#"{"rows":[{"name":"a"}]}"#,
    );

    let rows = Rows::new(&vector, &vector);
    assert_eq!(
        Borrowed { rows: &rows }
            .try_encode()
            .expect("borrowed owner"),
        br#"{"rows":[{"name":"a"}]}"#,
    );
}

#[test]
fn rejects_changed_sequence() {
    let names = [Row::from("a"), Row::from("b")];
    for (first, second) in [(1, 2), (2, 1)] {
        let value = Document::<Rows<'_>> {
            rows: Rows::new(&names[..first], &names[..second]),
        };
        let mut output = b"prefix".to_vec();
        let Err(error) = value.try_append(&mut output) else {
            panic!("changed sequence");
        };
        assert!(matches!(
            (first < second, error),
            (true, EncodeError::Capacity(_)) | (false, EncodeError::Length(_))
        ));
        assert_eq!(output, b"prefix");
    }
}
