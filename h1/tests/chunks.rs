#[test]
fn splits() {
    for (text, body) in [
        (&b"0\r\n\r\n"[..], &b""[..]),
        (
            b"a\r\n0123456789\r\n3\r\nabc\r\n00\r\n\r\n",
            b"0123456789abc",
        ),
        (
            b"1 ; a = \"x;\\\"y\";b=token\r\nz\r\n0;last\r\nT:1\r\nX:2\r\n\r\n",
            b"z",
        ),
        (b"3\r\na\r\n\r\n0\r\nContent-Length:99\r\n\r\n", b"a\r\n"),
    ] {
        let input = [text, b"NEXT"].concat();
        for cut in 0..=text.len() {
            for width in [1, 2, 3, 7, input.len()] {
                let mut chunks = sark_h1::Chunks::NEW;
                let mut data = Vec::new();
                let mut at = 0;
                let mut end = cut;
                loop {
                    let (part, used) = chunks.read(&input[at..end]).expect("chunk");
                    at += used;
                    assert!(at <= end);
                    match part {
                        sark_h1::Chunk::More => {
                            assert!(end < text.len());
                            end = input.len().min(end + width);
                        }
                        sark_h1::Chunk::Data(bytes) => {
                            assert!(!bytes.is_empty());
                            assert_eq!(input.subslice_range(bytes).expect("borrow").end, at);
                            data.extend_from_slice(bytes);
                        }
                        sark_h1::Chunk::End => break,
                    }
                }
                assert_eq!(at, text.len());
                assert_eq!(data, body);
            }
        }
    }
}

#[test]
fn malformed() {
    for text in [
        &b"g\r\n"[..],
        b"\r\n",
        b"8000000000000000",
        b"FFFFFFFFFFFFFFFF",
        b"00000000000000000g",
        b"1\n",
        b"1\ra",
        b"1;x\n",
        b"1;\r\n",
        b"1;x=\"\r\n",
        b"1;x=\0\r\n",
        b"1\r\na\n",
        b"1\r\nx\r!",
        b"0\r\n x:y\r\n",
        b"0\r\nx:y\n",
    ] {
        let mut chunks = sark_h1::Chunks::NEW;
        let mut rest = text;
        loop {
            match chunks.read(rest) {
                Err(error) => {
                    use sark::Refusal;
                    assert_eq!(error, Refusal::Bad);
                    break;
                }
                Ok((sark_h1::Chunk::Data(_), used)) => rest = &rest[used..],
                _ => panic!("{text:?}"),
            }
        }
    }
}

#[test]
fn largest() {
    let mut chunks = sark_h1::Chunks::NEW;
    assert!(matches!(
        chunks.read(b"0007FFFFFFFFFFFFFFF\r\nx"),
        Ok((sark_h1::Chunk::Data(b"x"), 22))
    ));
}
