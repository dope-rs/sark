use sark::press;

fn pack(text: &[u8]) -> Vec<u8> {
    use std::{
        io::Write as _,
        process::{Command, Stdio},
        thread::scope,
    };
    let mut child = Command::new("gzip")
        .args(["-c", "-9"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("gzip");
    let mut input = child.stdin.take().expect("input");
    scope(|scope| {
        scope.spawn(move || input.write_all(text).expect("text"));
        child.wait_with_output().expect("output").stdout
    })
}

#[test]
fn whole() {
    let long: Vec<u8> = (0..300_000_u32)
        .flat_map(|n| n.to_string().into_bytes())
        .collect();
    for text in [b"".as_slice(), b"a", b"hello hello hello", &long] {
        let size = text.len() as u32;
        let packed = pack(text);
        assert!(press::Press::unpack(&packed, size).as_deref() == Ok(text));
        assert!(press::Press::unpack(&packed, u32::MAX).as_deref() == Ok(text));
        let twice = [packed.clone(), packed.clone()].concat();
        assert!(press::Press::unpack(&twice, 2 * size) == Ok([text, text].concat()));
        if size != 0 {
            assert_eq!(
                press::Press::unpack(&packed, size - 1),
                Err(press::Fault::Long)
            );
            assert_eq!(
                press::Press::unpack(&twice, 2 * size - 1),
                Err(press::Fault::Long)
            );
        }
    }
}

#[test]
fn bomb() {
    let packed = pack(&vec![0; 10 << 20]);
    assert!(packed.len() < 20_000);
    assert_eq!(
        press::Press::unpack(&packed, 1 << 20),
        Err(press::Fault::Long)
    );
    assert_eq!(
        press::Press::unpack(&packed, 10 << 20).map(|text| text.len()),
        Ok(10 << 20)
    );
}

#[test]
fn broken() {
    let packed = pack(b"hello hello hello");
    assert_eq!(press::Press::unpack(b"", 10), Ok(Vec::new()));
    for end in 1..packed.len() {
        assert_eq!(
            press::Press::unpack(&packed[..end], 1000),
            Err(press::Fault::Broken),
            "{end}"
        );
    }
    for at in 0..packed.len() {
        let mut bad = packed.clone();
        bad[at] ^= 0x55;
        let read = press::Press::unpack(&bad, 1000);
        assert!(read != Ok(b"hello hello hello".to_vec()) || (4..10).contains(&at));
    }
}
