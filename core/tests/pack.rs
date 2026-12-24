use sark::{
    head,
    pack::{self, rows},
};

#[test]
fn integers() {
    use sark::pack::Integer;
    for (bits, first, number, wire) in [
        (5, 0, 10, &[10][..]),
        (5, 0, 1337, &[31, 154, 10]),
        (8, 0, 42, &[42]),
        (4, 0x10, 15, &[31, 0]),
        (8, 0, u32::MAX, &[255, 128, 254, 255, 255, 15]),
    ] {
        use sark::reply::Sheet;
        let mut out = Sheet::default();
        let (bytes, size) = Integer::spell(bits, first, number.into());
        out.run(&bytes[..size]);
        assert_eq!(out.text(), wire);
        let first = wire[0];
        for cut in 1..wire.len() {
            assert_eq!(Integer::after(bits, first, &wire[1..cut]), None);
        }
        out.run([10]);
        let read = Integer::after(bits, first, &out.text()[1..]);
        assert_eq!(read, Some((number, &[10][..])));
    }
    for bad in [
        &[255, 129, 254, 255, 255, 15][..],
        &[255, 128, 128, 128, 128, 16],
        &[255, 128, 128, 128, 128, 128, 1],
    ] {
        assert_eq!(Integer::after(8, bad[0], &bad[1..]), None);
    }
}

#[test]
fn symbols() {
    let hex = "ffc7fffd8fffffe2fffffe3fffffe4fffffe5fffffe6fffffe7fffffe8ffffea\
        fffffff3fffffa7fffffabffffffdfffffebfffffecfffffedfffffeefffffef\
        ffffff0ffffff1ffffff2fffffffbfffffcffffffd3fffffd7fffffdbfffffdf\
        fffffe3fffffe7fffffebfffffed4fe3f9ffaffcabf1febfafefe7fdfd2cbb00\
        089969b71d79fb9f7fff20ffbff3ff50ddbd7f061c58f265cd9f469d5af66ddd\
        bf871e5f9cff7ff7fffc3ff9ffe45fff4719242cb34e6e9d68a6a3d7dac426de\
        fe3cfaf7fffbfe7ffbffdffffffcfffe6ffff4bfff9ffffa3fffd3ffff53fffd\
        5ffffb3fffeb7fffdaffffb7ffff73fffeeffffdeffffebffffbfffffd9ffffd\
        bfffebffffe0ffffeeffffc3ffff8bffff1ffffe4fffee7fffb1ffff97fffd9f\
        fffcdffff9fffffbffffdafffeeffff4ffffb7fffee7fffe8ffffd3fffdeffff\
        d5fffeeffffbdffffe1fffdfffff7fffff5ffffecffff07fff87fffe0ffff17f\
        ffedffff87ffff77fffeffffeaffff8bfffe3ffff93ffff87fffcbffff37ffff\
        1fffff83ffffe1fffebfffe3ffff3fffff2ffffa3ffffd9fffff17ffffc7ffff\
        f27ffffdefffffbffffff2fffff8fffffb7fff97fff8fffffe6fffffc1fffff8\
        7ffffe7fffffc5ffffe5fffe4ffff2fffffd1fffff4ffffffefffffe3fffffc9\
        fffff97fffb3ffffcffffb7fffcdffff4ffff9ffffd1ffffcffffeaffffaffff\
        fddffffeffffff4fffff5fffffabffffa7ffffd7fffff9bffffecfffffb7ffff\
        f3fffffe8fffffd3fffffabfffff5fffffff7ffffecfffffdbfffffbbfffff7f\
        fffff0fffffbbf";
    let bytes: Vec<_> = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect();
    let mut out = [0; 264];
    let (count, _) = pack::Huffman::decode(pack::Coded::new(&bytes), 0, &mut out)
        .expect("code")
        .expect("room");
    assert_eq!(count, 256);
    assert!(out[..256].iter().copied().eq(0..=255));
    assert_eq!(
        pack::Huffman::decode(pack::Coded::new(&bytes), 0, &mut out[..255]),
        Some(Err(pack::Full))
    );
    let room = pack::Huffman::room(0);
    let none = pack::Huffman::decode(pack::Coded::new(&[]), 0, &mut out[..room]);
    assert_eq!(none, Some(Ok((0, pack::Marks::NONE))));
    for bad in [&[255][..], &[0x18], &[255; 4], &[255, 255, 255, 252, 0x1f]] {
        assert_eq!(
            pack::Huffman::decode(pack::Coded::new(bad), 0, &mut out),
            None
        );
    }
}

const BITS: [u8; 257] = [
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28,
    28, 28, 28, 28, 28, 28, 28, 28, 6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6, 5, 5,
    5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10, 13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
    7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6, 15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6,
    6, 5, 6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28, 20, 22, 20, 20, 22, 22, 22, 23, 22,
    23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24, 22,
    21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20,
    22, 22, 22, 23, 22, 22, 23, 26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19,
    21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27, 20, 24, 20, 21, 22, 21, 21, 23, 22,
    22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26, 30,
];

struct Model {
    codes: Vec<(u32, u8)>,
}

impl Model {
    fn new() -> Self {
        let mut codes = vec![(0, 0); BITS.len()];
        let mut code = 0;
        for width in 1..=30 {
            code <<= 1;
            for (symbol, bits) in BITS.iter().enumerate() {
                if *bits == width {
                    codes[symbol] = (code, width);
                    code += 1;
                }
            }
        }
        Self { codes }
    }

    fn write(&self, text: &[u8]) -> Vec<u8> {
        let mut bits = Vec::new();
        for byte in text {
            let (code, width) = self.codes[usize::from(*byte)];
            bits.extend((0..width).rev().map(|at| code >> at & 1 == 1));
        }
        while bits.len() % 8 != 0 {
            bits.push(true);
        }
        bits.chunks(8)
            .map(|byte| byte.iter().fold(0, |all, bit| all << 1 | u8::from(*bit)))
            .collect()
    }

    fn read(&self, coded: &[u8]) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        let (mut code, mut width) = (0u32, 0);
        for byte in coded {
            for at in (0..8).rev() {
                code = code << 1 | u32::from(byte >> at & 1);
                width += 1;
                if let Some(symbol) = self.codes.iter().position(|row| *row == (code, width)) {
                    out.push(u8::try_from(symbol).ok()?);
                    (code, width) = (0, 0);
                } else if width == 30 {
                    return None;
                }
            }
        }
        (width < 8 && code == (1 << width) - 1).then_some(out)
    }
}

#[test]
fn coded() {
    let model = Model::new();
    let mut seed = 5u64;
    let mut next = |most: usize| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) as usize % most
    };
    let path = b"abcdefghijklmnopqrstuvwxyz0123456789/-._~?=&%ABCXYZ:@ ";
    for round in 0..9_000 {
        let count = next(40);
        let text: Vec<u8> = (0..count)
            .map(|_| match round % 3 {
                0 => path[next(path.len())],
                1 => next(128) as u8,
                _ => next(256) as u8,
            })
            .collect();
        let wire = model.write(&text);
        let (mut code, bits) = pack::Huffman::code::<512>(&text).expect("room");
        if bits % 8 != 0 {
            code[bits / 8] |= 0xff >> (bits % 8);
        }
        assert_eq!(code[..bits.div_ceil(8)], wire);
        assert_eq!(
            pack::Huffman::code::<8>(&text).is_some(),
            wire.len() <= 8,
            "{text:?}"
        );
        let mut out = vec![0; pack::Huffman::room(wire.len())];
        let coded = pack::Coded::new(&wire);
        let (count, marks) = pack::Huffman::decode(coded, 0, &mut out)
            .expect("code")
            .expect("room");
        assert_eq!(&out[..count], text);
        assert_eq!(
            marks.has_any(pack::Marks::CONTROL),
            text.iter().any(|byte| matches!(byte, 0 | b'\r' | b'\n'))
        );
        assert_eq!(marks.has_any(pack::Marks::QUERY), text.contains(&b'?'));
        let is_odd = |byte: &u8| *byte >= 128 || *byte != b'?' && !path.contains(byte);
        if round % 3 == 0 || text.contains(&b'%') || text.iter().any(|byte| *byte >= 128) {
            let is_odd = text.iter().any(|byte| b"% ".contains(byte) || is_odd(byte));
            assert_eq!(marks.has_any(pack::Marks::PATH), is_odd, "{text:?}");
        }
        if count != 0 {
            let from = usize::from(BITS[usize::from(text[0])]);
            let rest = pack::Huffman::decode(coded, from, &mut out);
            assert_eq!(rest.map(|rest| rest.expect("room").0), Some(count - 1));
            assert_eq!(&out[..count - 1], &text[1..]);
            let small = pack::Huffman::decode(coded, 0, &mut out[..count - 1]);
            assert_eq!(small, Some(Err(pack::Full)));
        }
        let noise: Vec<u8> = (0..next(14)).map(|_| next(256) as u8 | 128).collect();
        let mut out = [0; 32];
        let read = pack::Huffman::decode(pack::Coded::new(&noise), 0, &mut out);
        let read = read.map(|read| out[..read.expect("room").0].to_vec());
        assert_eq!(read, model.read(&noise), "{noise:?}");
    }
}

#[test]
fn path() {
    let coded = b"\x62\x31\xa0\xb4\x1a\xa2\x8b\xfc\x1c\x01\xf8\x8e\x00\xff";
    let mut out = [0; 64];
    let read = pack::Huffman::decode(pack::Coded::new(coded), 0, &mut out);
    let count = read.expect("code").expect("room").0;
    assert_eq!(&out[..count], b"/baseline2?a=1&b=1");
}

const GET: [(&[u8], &[u8]); 4] = [
    (b":method", b"GET"),
    (b":scheme", b"https"),
    (b":path", b"/?x"),
    (b":authority", b"a"),
];

struct Read {
    text: rows::Pad,
    rows: rows::Rows,
    tally: rows::Tally<'static>,
}

impl Read {
    fn new() -> Self {
        Self {
            text: rows::Pad::default(),
            rows: rows::Rows::default(),
            tally: rows::Tally::default(),
        }
    }

    fn section(&mut self, fields: &[(&[u8], &[u8])]) -> rows::Section<'_> {
        let mut open = self.rows.open(&mut self.tally);
        self.text.cut(0);
        for &(name, value) in fields {
            use sark::pack::rows::Part;
            let label = self.text.label(Part::Plain(name)).expect("room");
            let row = self.text.row(label, Part::Plain(value)).expect("room");
            assert_eq!(row.size(), 32 + name.len() + value.len());
            open.add(&row);
        }
        open.close(&mut self.text).expect("room");
        rows::Section::new(&self.rows, &self.text, &self.tally)
    }

    fn head(&mut self, fields: &[(&[u8], &[u8])]) -> Result<head::Head<'_>, rows::Fault> {
        let section = Box::leak(Box::new(self.section(fields)));
        section.sound().map(|sound| sound.head())
    }
}

#[test]
fn pseudo() {
    let mut read = Read::new();
    let mut fields = GET.to_vec();
    for (i, field) in GET.into_iter().enumerate() {
        let mut rest = fields.clone();
        rest.remove(i);
        assert_eq!(read.head(&rest).err(), Some(rows::Fault::Bad));
        rest.push(field);
        assert!(read.head(&rest).is_ok());
        rest.push(field);
        assert_eq!(read.head(&rest).err(), Some(rows::Fault::Bad));
    }
    for (i, bad) in [
        (0, b"".as_slice()),
        (0, b"GET?"),
        (1, b""),
        (1, b"1x"),
        (2, b"*"),
        (2, b"x"),
        (3, b"a@b"),
    ] {
        let mut wrong = GET;
        wrong[i].1 = bad;
        assert_eq!(read.head(&wrong).err(), Some(rows::Fault::Bad));
    }
    fields[0].1 = b"OTHER";
    assert_eq!(read.head(&fields).err(), Some(rows::Fault::Unknown));
    fields.push((b":status", b"200"));
    assert_eq!(read.head(&fields).err(), Some(rows::Fault::Bad));
    fields.pop();
    fields[0].1 = b"OPTIONS";
    fields[2].1 = b"*";
    assert_eq!(read.head(&fields).expect("star").target.path, b"*");
    fields[0].1 = b"CONNECT";
    fields[2].1 = b"/";
    assert!(read.head(&fields).is_err());
    fields.push((b":protocol", b"websocket"));
    assert_eq!(
        read.head(&fields).expect("extended").body.upgrade,
        Some(b"websocket".as_slice())
    );
    for i in 1..4 {
        let mut bad = fields.clone();
        bad.remove(i);
        assert!(read.head(&bad).is_err());
    }
    fields.push(fields[4]);
    assert!(read.head(&fields).is_err());
    fields.truncate(4);
    assert!(read.head(&[fields[0], fields[3]]).is_ok());
    assert!(read.head(&[fields[0], (b"host", b"a")]).is_err());
}

#[test]
fn first() {
    let mut read = Read::new();
    let fields = [
        (b":path".as_slice(), b"bad".as_slice()),
        (b":method", b"OTHER"),
    ];
    assert_eq!(read.head(&fields).err(), Some(rows::Fault::Bad));
}

#[test]
fn known() {
    use sark::head::Coding;
    let mut fields = GET.to_vec();
    fields.extend_from_slice(&[
        (b"accept-encoding", b"gzip"),
        (b"accept-encoding", b"br"),
        (b"expect", b"100-continue"),
        (b"content-type", b"plain"),
    ]);
    let mut read = Read::new();
    let parsed = read.head(&fields).expect("known fields");
    assert!(parsed.body.expect);
    assert_eq!(parsed.accept.weight(Coding::Gzip), 1000);
    assert_eq!(parsed.accept.weight(Coding::Brotli), 1000);
    for field in [
        (b"content-type".as_slice(), b"other".as_slice()),
        (b"expect", b"unknown"),
    ] {
        fields.push(field);
        assert_eq!(read.head(&fields).err(), Some(rows::Fault::Bad));
        fields.pop();
    }
}

#[test]
fn lines() {
    use dope_manifold::io::Seen;
    use dope_test::{Clock, Turn};
    use sark::{Refusal, Spare};
    let mut read = Read::new();
    let mut fields = GET.to_vec();
    for name in [
        b"connection".as_slice(),
        b"proxy-connection",
        b"keep-alive",
        b"transfer-encoding",
        b"upgrade",
        b"te",
        b"",
        b"A",
        b"a:b",
        b"a b",
        b"\xff",
        b":status",
        b":protocol",
        b"host",
        b"content-length",
    ] {
        fields.push((name, b"bad"));
        assert_eq!(read.head(&fields).err(), Some(rows::Fault::Bad), "{name:?}");
        fields.pop();
    }
    for value in [
        b" a".as_slice(),
        b"\ta",
        b"x ",
        b"x\t",
        b"x\0",
        b"\rx",
        b"x\ny",
    ] {
        fields.push((b"x", value));
        assert!(read.head(&fields).is_err());
        fields.pop();
    }
    fields.extend_from_slice(&[
        (b"host", b"a"),
        (b"te", b"Trailers"),
        (b"content-length", b"3"),
        (b"content-type", b"text"),
        (b"!#$%&'*+-.^_\x60|~09", b"x\t\xff"),
        (b"x", b""),
    ]);
    let section = read.section(&fields);
    let sound = section.sound().expect("lines");
    let result = sound.head();
    assert_eq!(result.target.query, b"x");
    assert_eq!(result.body.length, Some(3));
    assert_eq!(result.body.media, Some(b"text".as_slice()));
    let turn = Turn::new();
    let pass = turn.pass(Clock::tick(0));
    let seen = Seen::from(&pass);
    let mut spare = Spare::new(0);
    let kept = sound.whole(&mut spare, &result, b"abc", &seen);
    let kept = kept.expect("whole");
    let copy = kept.head();
    assert_eq!((copy.lines.count(), kept.body()), (6, b"abc".as_slice()));
    assert_eq!(copy.target, result.target);
    assert_eq!((copy.verb, copy.host), (result.verb, result.host));
    assert_eq!(copy.body.media, result.body.media);
    assert!(copy.text.ends_with(b"x:\n"));
    let some = sound.keep::<()>(&mut spare, (&result, b""), (2, false), &seen);
    assert!(some.expect("room").head().lines.is_empty());
    let long = sound.keep::<()>(&mut spare, (&result, b"abc"), (2, false), &seen);
    assert_eq!(long.err(), Some(Refusal::Large));
    let poor = Turn::poor();
    let pass = poor.pass(Clock::tick(0));
    let none = sound.whole(&mut spare, &result, &[7; 1025], &Seen::from(&pass));
    assert_eq!(none.err(), Some(Refusal::Busy));
    fields.remove(3);
    assert_eq!(
        read.head(&fields)
            .expect("host")
            .host
            .expect("present")
            .get(),
        b"a"
    );
    for field in [
        (b"host".as_slice(), b"a".as_slice()),
        GET[3],
        (b"content-length", b"3"),
    ] {
        fields.push(field);
        assert!(read.head(&fields).is_err());
        fields.pop();
    }
}

#[test]
fn late() {
    let mut read = Read::new();
    let mut fields = GET.to_vec();
    fields.insert(3, (b"x", b"y"));
    assert_eq!(read.head(&fields).err(), Some(rows::Fault::Bad));
    let long = vec![b'a'; head::LIMIT];
    let mut fields = GET.to_vec();
    fields.push((b"x", &long));
    assert_eq!(read.head(&fields).err(), Some(rows::Fault::Long));
}

/// the head of an answer: its status once and in front, and nothing that only a request says
#[test]
fn answer() {
    const OK: (&[u8], &[u8]) = (b":status", b"200");
    let mut read = Read::new();
    let good = [OK, (b"content-length", b"3"), (b"x", b"y"), (b"x", b"")];
    let section = read.section(&good);
    let answer = section.answer().expect("an answer");
    assert_eq!((answer.status(), answer.length()), (200, Some(3)));
    assert_eq!(answer.lines().collect::<Vec<_>>(), good[1..]);
    let section = read.section(&[(b":status", b"103")]);
    let answer = section.answer().expect("one that another follows");
    assert_eq!((answer.status(), answer.length()), (103, None));
    let long = vec![b'a'; head::LIMIT];
    for (bad, why) in [
        (vec![], rows::Fault::Bad),
        (vec![(b"x".as_slice(), b"y".as_slice())], rows::Fault::Bad),
        (vec![(b"x", b"y"), OK], rows::Fault::Bad),
        (vec![OK, OK], rows::Fault::Bad),
        (vec![OK, GET[2]], rows::Fault::Bad),
        (vec![OK, (b":protocol", b"websocket")], rows::Fault::Bad),
        (vec![OK, (b"connection", b"close")], rows::Fault::Bad),
        (vec![OK, (b"X", b"y")], rows::Fault::Bad),
        (vec![OK, (b"x", b"y\n")], rows::Fault::Bad),
        (
            vec![OK, (b"content-length", b"3"), (b"content-length", b"4")],
            rows::Fault::Bad,
        ),
        (vec![(b":status", b"")], rows::Fault::Bad),
        (vec![(b":status", b"20")], rows::Fault::Bad),
        (vec![(b":status", b"2000")], rows::Fault::Bad),
        (vec![(b":status", b"099")], rows::Fault::Bad),
        (vec![(b":status", b"2x0")], rows::Fault::Bad),
        (vec![OK, (b"x", &long)], rows::Fault::Long),
    ] {
        let section = read.section(&bad);
        assert_eq!(section.answer().err(), Some(why), "{bad:?}");
    }
    assert!(
        read.section(&[OK]).trailers().is_err(),
        "none behind a body"
    );
    assert!(read.section(&[OK]).sound().is_err(), "none in a request");
}
