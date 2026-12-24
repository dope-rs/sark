mod common;

use dope_test::http3;
use sark::pack::qpack;

const GET: &[u8] = b"\x01\x08\0\0\xd1\xd7\xc1\x50\x01a";
/// `content-type: application/json`, a row of the static table
const JSON: &[u8] = b"\xee";

fn ask(verb: &str, path: &str, fields: &[u8]) -> Vec<u8> {
    let verbs = ["CONNECT", "DELETE", "GET", "HEAD", "OPTIONS", "POST"];
    let row = verbs.iter().position(|known| *known == verb);
    http3::Frame::head(15 + row.expect("verb") as u8, path, fields)
}

#[test]
fn whole() {
    let log = common::play(&[(0, GET, true)]);
    assert_eq!(log.control, [0, 4, 9, 1, 0, 7, 0, 6, 128, 0, 64, 0]);
    assert_eq!(log.reply(0, 200), b"ok");
    assert_eq!((log.routes, log.calls), (1, 1));
}

/// what was read out of the code of a query stays read, whenever the end comes
#[test]
fn both() {
    use sark::pack::Huffman;
    let (mut code, bits) = Huffman::code::<32>(b"/both?n=5").expect("short");
    let size = bits.div_ceil(8);
    code[size - 1] |= (1 << (8 * size - bits)) as u8 - 1;
    let front = b"\0\0\xd1\xd7\x50\x01a\x51";
    let front = [front, &[128 | size as u8][..]].concat();
    let head = http3::Frame::wire(1, &[&front, &code[..size], b"\x21x\x01y"].concat());
    let want = br#"Some(Some(5)) Some(Some("y"))"#;
    assert_eq!(common::play(&[(0, &head, true)]).reply(0, 200), want);
    let log = common::play(&[(0, &head, false), (0, b"", true)]);
    assert_eq!(log.reply(0, 200), want);
}

#[test]
fn gathered() {
    let head = ask("POST", "/x", JSON);
    let wire = [&head[..], b"\0\x03abc"].concat();
    let log = common::play(&[(0, &wire, true)]);
    assert_eq!(log.reply(0, 200), b"abc");
    assert_eq!((log.routes, log.calls), (1, 1));
    let log = common::play(&[(0, &head, false), (0, b"\0\x03a", false), (0, b"bc", true)]);
    assert_eq!(log.reply(0, 200), b"abc");
    assert_eq!((log.routes, log.calls), (2, 1));
}

#[test]
fn critical() {
    for (bytes, code) in [
        (&[1][..], 0x103),
        (&[0, 0, 0], 0x10a),
        (&[0, 4, 0, 4, 0], 0x105),
        (&[0, 4, 0, 1, 0], 0x105),
        (&[0, 4, 0, 2, 0], 0x105),
        (&[0, 4, 1, 1], 0x106),
        (&[0, 4, 2, 2, 0], 0x109),
        (&[0, 4, 2, 8, 2], 0x109),
        (&[0, 4, 6, 64, 64, 1, 64, 64, 1], 0x109),
        (&[0, 4, 4, 6, 2, 6, 2], 0x109),
        (&[0, 4, 0, 7, 2, 1, 0], 0x106),
        (&[0, 4, 0, 7, 1, 1, 7, 1, 2], 0x108),
        (&[0, 4, 0, 13, 1, 2, 13, 1, 1], 0x108),
        (&[0, 4, 0, 13, 1, 1, 3, 1, 0], 0x108),
        (&[0, 4, 0, 128, 15, 7, 0, 1, 2], 0x108),
        (&[0, 4, 0, 128, 15, 7, 0, 2, 65, 144], 0x108),
        (&[0, 4, 0, 128, 15, 7, 1, 1, 0], 0x108),
        (&[2, 63, 226, 31], 0x201),
        (&[2, 33], 0x201),
        (&[2, 63, 0], 0x201),
        (&[2, 32, 32, 33], 0x201),
        (&[2, 32, 0], 0x201),
        (&[2, 0], 0x201),
        (&[2, 192, 1, 97], 0x201),
        (&[3, 128], 0x202),
        (&[3, 0], 0x202),
        (
            &[3, 127, 255, 255, 255, 255, 255, 255, 255, 255, 128],
            0x202,
        ),
    ] {
        assert_eq!(
            common::play(&[(2, bytes, false)]).closed,
            Some(code),
            "{bytes:?}"
        );
    }
    for kind in [0, 2, 3] {
        let ty = &[kind][..];
        assert_eq!(common::play(&[(2, ty, true)]).closed, Some(0x104));
        assert_eq!(
            common::play(&[(2, ty, false), (6, ty, false)]).closed,
            Some(0x103)
        );
        assert_eq!(
            common::play(&[(2, ty, false), (2, b"", false)]).closed,
            Some(0x104)
        );
    }
}

/// Chrome and Edge say with their second request that they keep no rows, as we have asked them
#[test]
fn rowless() {
    let none = [32; 300];
    let log = common::play(&[
        (2, &[2], false),
        (0, GET, true),
        (2, &none[..1], false),
        (4, GET, true),
        (2, &none, false),
        (8, GET, true),
        (2, &none[..1], false),
        (2, &none[..1], false),
        (12, GET, true),
        (6, &[2, 32], false),
    ]);
    for id in [0, 4, 8, 12] {
        assert_eq!(log.reply(id, 200), b"ok", "{id}");
    }
    assert_eq!(log.closed, Some(0x103));
    let log = common::play(&[(2, &[2, 32], false), (0, GET, true), (2, &[33], false)]);
    assert_eq!(
        (log.reply(0, 200), log.closed),
        (b"ok".to_vec(), Some(0x201))
    );
}

#[test]
fn grease() {
    let log = common::play(&[
        (2, &[0, 4, 2, 33], false),
        (2, &[1, 64, 33, 2, 5], false),
        (
            2,
            &[6, 13, 1, 5, 7, 1, 3, 128, 15, 7, 0, 4, 0, 117, 61, 49],
            false,
        ),
        (6, &[3, 64], false),
        (10, &[33], false),
        (14, &[64], true),
        (0, &[33, 3, 1], false),
        (0, &[2, 3], false),
        (0, GET, true),
    ]);
    assert_eq!(log.stops, [(10, 0x103)]);
    assert_eq!(log.reply(0, 200), b"ok");
}

/// what stands in a frame that nobody knows is no frame, wherever its parts end
#[test]
fn skipped() {
    let inner = b"\x01\x02ab\x01\x02cd\x01";
    let wire = [&b"\x21\x09"[..], inner, GET].concat();
    for at in 2..11 {
        let (one, two) = wire.split_at(at);
        let log = common::play(&[(0, one, false), (0, two, true)]);
        assert_eq!(log.reply(0, 200), b"ok", "{at}");
        assert_eq!((log.routes, log.calls), (1, 1), "{at}");
    }
}

#[test]
fn priority() {
    let mut steps: Vec<_> = (0..51).map(|n| (4 * n, b"".as_slice(), false)).collect();
    steps.push((2, &[0, 4, 0, 128, 15, 7, 0, 2, 65, 144], false));
    steps.push((204, GET, true));
    assert_eq!(common::play(&steps).reply(204, 200), b"ok");
}

/// a browser says how urgent each of its requests is; what is passed over is no flood
#[test]
fn urgent() {
    let mut wire = vec![0, 4, 0];
    for _ in 0..300 {
        wire.extend([0x80, 0x0f, 0x07, 0, 5, 0, b'u', b'=', b'1', b',']);
        wire.extend([33, 0, 13, 1, 9]);
    }
    let post = ask("POST", "/x", JSON);
    let grease = [33, 0].repeat(300);
    let body = [&grease, &post, &[0; 600][..], &grease].concat();
    let log = common::play(&[(2, &wire, false), (0, &body, true), (4, GET, true)]);
    assert_eq!((log.closed, log.reply(4, 200)), (None, b"ok".to_vec()));
    assert_eq!(log.reply(0, 200), b"");
}

#[test]
fn flood() {
    let mut settings = vec![0, 4, 66, 0];
    for i in 0..128 {
        settings.extend([64, 128 + i, 64, 0]);
    }
    assert_eq!(common::play(&[(2, &settings, false)]).closed, Some(0x107));
    let cuts: Vec<_> = (0..128).map(|n| (4 * n, b"".as_slice(), false)).collect();
    assert_eq!(common::play(&cuts).closed, Some(0x107));
}

#[test]
fn errors() {
    for (input, code) in [
        (&[0, 0][..], 0x105),
        (&[4, 0], 0x105),
        (&[1, 2, 0], 0x106),
        (&[1, 2, 1, 0], 0x200),
        (&[1, 3, 0, 0, 128], 0x200),
        (&[1, 3, 0, 0, 0xff], 0x200),
    ] {
        assert_eq!(
            common::play(&[(0, input, true)]).closed,
            Some(code),
            "{input:?}"
        );
    }
    let log = common::play(&[(0, &[1, 2, 0, 0], true), (4, GET, true)]);
    assert_eq!(log.resets, [(0, 0x10e)]);
    assert_eq!(log.reply(4, 200), b"ok");
}

#[test]
fn sections() {
    for field in [
        &b"\xd1"[..],
        b"\xd9",
        b"\x21X\x01a",
        b"\x21x\x01 ",
        b"\x21x\x01\n",
        b"\x22te\x04gzip",
        b"\x27\x03connection\x01x",
        b"\x24host\x01b",
        b"\xee\xc1",
        b"\x54\x01x",
    ] {
        let mut wire = GET.to_vec();
        wire[1] += field.len() as u8;
        wire.extend_from_slice(field);
        assert_eq!(
            common::play(&[(0, &wire, true)]).resets,
            [(0, 0x10e)],
            "{field:?}"
        );
    }
    let bomb = [&[0, 0], &[255, 22].repeat(8000)[..]].concat();
    section(&bomb).reply(0, 431);
    let mut wire = vec![1, 65, 208];
    wire.extend_from_slice(&GET[2..]);
    wire.extend([194; 456]);
    let log = common::play(&[(0, &wire, true), (4, &[1, 128, 0, 64, 0], false)]);
    log.reply(0, 431);
    log.reply(4, 431);
    assert_eq!(log.stops, [(4, 0x100)]);
    assert_eq!(log.routes, 0);
}

fn section(section: &[u8]) -> common::Log {
    common::play(&[(0, &http3::Frame::wire(1, section), true)])
}

/// it ends between two of its rows or not at all
#[test]
fn ends() {
    let literal = b"\0\0\x51\x0b/index.html\xd1\xd7\x50\x01a";
    let statics = b"\0\0\xd1\xd7\xc1\x70\x01a\xff\x23\x31x\x01a\x29\x1f\x81\x1f";
    for (bytes, ends) in [
        (&literal[..], &[2, 15, 16, 17, 20][..]),
        (statics, &[2, 3, 4, 5, 8, 10, 14, 18]),
    ] {
        for cut in 0..=bytes.len() {
            let closed = (!ends.contains(&cut)).then_some(0x200);
            assert_eq!(section(&bytes[..cut]).closed, closed, "{bytes:?} {cut}");
        }
        assert_eq!(section(bytes).reply(0, 200), b"ok");
    }
}

/// what leans on rows that nobody keeps, and what is no row
#[test]
fn broken() {
    let lines = b"\xd1\xd7\xc1\x50\x01a";
    let fronts = (0..16).map(|bit| [&u16::to_be_bytes(1 << bit)[..], lines].concat());
    let rows: [&[u8]; 9] = [
        &[128],
        &[64, 0],
        &[16],
        &[0, 0],
        &[255, 36],
        &[95, 84, 0],
        &[41, 255, 0],
        &[81, 129, 255],
        &[255; 9],
    ];
    let rows = rows.map(|row| [&[0, 0], row].concat());
    for bytes in fronts.chain(rows) {
        assert_eq!(section(&bytes).closed, Some(0x200), "{bytes:?}");
    }
}

/// a row of the static table is what its letters say, named whole, by half or not at all
#[test]
fn statics() {
    let number = |first, bits, value: usize| {
        use sark::pack::Integer;
        let (bytes, size) = Integer::spell(bits, first, value as u64);
        bytes[..size].to_vec()
    };
    let base = [
        (":method", "GET"),
        (":scheme", "https"),
        (":path", "/seen"),
        (":authority", "a"),
    ];
    let ways = [0, 1, 2].map(|way| {
        let heads = qpack::ROWS.iter().enumerate().map(|(at, (name, value))| {
            let [name, text] = [name, value].map(|text| str::from_utf8(text).expect("letters"));
            let row = match way {
                0 => http3::Frame::field(name, text),
                1 => number(0xc0, 6, at),
                _ => [&number(0x50, 4, at)[..], &number(0, 7, value.len()), value].concat(),
            };
            let lines = base.iter().filter(|line| line.0 != name);
            let lines = lines.flat_map(|(name, value)| http3::Frame::field(name, value));
            let lines: Vec<u8> = lines.collect();
            let parts = if name.starts_with(':') {
                [&[0, 0], &row[..], &lines]
            } else {
                [&[0, 0], &lines[..], &row]
            };
            http3::Frame::wire(1, &parts.concat())
        });
        let heads: Vec<_> = heads.collect();
        let steps = heads.iter().enumerate();
        let steps: Vec<_> = steps
            .map(|(at, head)| (4 * at as u16, &head[..], true))
            .collect();
        let log = common::play(&steps);
        let good = log.replies.iter().filter(|reply| !reply.is_empty()).count();
        assert!(good > 66, "{good} {:?}", log.closed);
        told(log)
    });
    assert_eq!(ways[0], ways[1]);
    assert_eq!(ways[0], ways[2]);
}

/// a status is said by its row of the static table, and in figures where it has none
#[test]
fn status() {
    let rows = qpack::ROWS.iter().enumerate();
    let rows = rows.filter(|(_, (name, code))| *name == b":status" && code[0] != b'1');
    let rows = rows.map(|(at, (_, code))| {
        let at = at as u8;
        let line = if at < 63 {
            vec![0xc0 | at]
        } else {
            vec![0xff, at - 63]
        };
        (str::from_utf8(code).expect("figures"), line)
    });
    let mut cases: Vec<_> = rows.collect();
    assert_eq!(cases.len(), 12);
    for code in [
        "201", "301", "307", "401", "405", "410", "426", "429", "502", "599",
    ] {
        cases.push((code, [b"\x5f\x0a\x03", code.as_bytes()].concat()));
    }
    let heads = cases.iter();
    let heads = heads.map(|(code, _)| ask("GET", &format!("/as/{code}"), b""));
    let heads: Vec<_> = heads.collect();
    let steps = heads.iter().enumerate();
    let steps: Vec<_> = steps
        .map(|(at, head)| (4 * at as u16, &head[..], true))
        .collect();
    let log = common::play(&steps);
    for ((code, line), reply) in cases.iter().zip(&log.replies) {
        let front = reply.get(5..).unwrap_or_default();
        let want = [&[0, 0], &line[..], b"\x56\x1d"].concat();
        assert!(front.starts_with(&want), "{code}: {front:?}");
    }
    assert_eq!(log.replies.len(), cases.len());
}

/// whatever a section holds, its stream or its connection has an end
#[test]
fn hostile() {
    let mut dice = dope_test::Dice(23);
    for _ in 0..400 {
        let mut bytes = vec![0, 0];
        bytes.extend((0..dice.roll(40)).map(|_| dice.roll(256) as u8));
        let log = section(&bytes);
        let is_over = !log.resets.is_empty() || !log.replies.concat().is_empty();
        assert!(log.closed == Some(0x200) || is_over, "{bytes:?}");
    }
}

/// nobody opens a tunnel over HTTP/3, wherever it would lead
#[test]
fn tunnel() {
    let plain = b"\x01\x06\0\0\xcf\x50\x01a";
    let long = ask(
        "CONNECT",
        "/x",
        &http3::Frame::field(":protocol", "websocket"),
    );
    let log = common::play(&[
        (0, plain, true),
        (4, &long, true),
        (8, &long, false),
        (12, &[&long[..], b"\0\x03abc"].concat(), true),
    ]);
    for id in [0, 4, 8, 12] {
        assert_eq!(log.reply(id, 400), b"", "{id}");
    }
    assert_eq!((log.stops, log.routes), (vec![(8, 0x100)], 0));
}

#[test]
fn limits() {
    let head = b"\x01\x0d\0\0\xd4\xd7\xc1\x50\x01a\xee\x54\x02";
    let log = common::play(&[
        (0, GET, false),
        (4, &[&head[..], b"13"].concat(), false),
        (8, b"\x01\x09\0\0\xd4\xd7\xc1\x50\x01a\xee", false),
        (8, b"\0\x0d1234567890123", true),
        (12, &ask("POST", "/flow", JSON), false),
        (16, &ask("GET", "/miss", b""), false),
    ]);
    log.reply(0, 415);
    log.reply(4, 413);
    log.reply(8, 413);
    log.reply(12, 200);
    log.reply(16, 404);
    assert_eq!(log.stops, [0, 4, 12, 16].map(|id| (id, 0x100)));
    assert_eq!((log.routes, log.calls), (6, 1));
}

#[test]
fn refused() {
    let head = ask("POST", "/own", JSON);
    let long = ask("POST", "/own", b"\xee\x54\x0213");
    let body = b"\0\x0d1234567890123";
    let log = common::play(&[
        (0, &long, false),
        (4, &[&head[..], body].concat(), true),
        (8, &head, false),
        (8, body, false),
        (12, &head, false),
        (12, body, true),
    ]);
    for id in [0, 4, 8, 12] {
        assert_eq!(log.reply(id, 200), b"own", "{id}");
    }
    assert_eq!(log.stops, [(0, 0x100), (8, 0x100)]);
    assert_eq!(log.calls, 0);
}

#[test]
fn cuts() {
    let head = ask("POST", "/four", JSON);
    for (body, want) in [
        (&b"\0\x04abcd"[..], b"abcd"),
        (b"\0\x01a\0\x01b\0\x01c\0\x01d", b"abcd"),
        (b"\0\x03abc\0\0\x21\x03any\0\x05defgh", b"abcd"),
        (b"\0\x02ab\0\x02cd\x01\x02\0\0", b"abcd"),
        (b"\0\x01a\x21\0\0\x06bcdefg\x21\x01z\x01\x02\0\0", b"abcd"),
    ] {
        for cut in 0..=body.len() {
            let log = common::play(&[
                (0, &[&head[..], &body[..cut]].concat(), false),
                (0, &body[cut..], true),
                (4, GET, true),
            ]);
            assert_eq!(log.closed, None, "{body:?} {cut}");
            assert_eq!(log.reply(0, 200), want, "{body:?} {cut}");
            assert_eq!(log.reply(4, 200), b"ok");
        }
    }
    for body in [&b"\0\x03abc"[..], b"\0\x01a\0\x02bc\x01\x02\0\0"] {
        for cut in 0..=body.len() {
            let log = common::play(&[
                (0, &[&head[..], &body[..cut]].concat(), false),
                (0, &body[cut..], true),
            ]);
            assert_eq!(log.reply(0, 200), b"short", "{body:?} {cut}");
        }
    }
}

#[test]
fn unread() {
    let head = ask("POST", "/skip", b"\x54\x013");
    let log = common::play(&[
        (0, &[&head[..], b"\0\x02ab"].concat(), true),
        (4, &[&head[..], b"\0\x03abc\x01\x03\0\0\xc1"].concat(), true),
        (
            8,
            &[&head[..], b"\0\x01a\x21\0\0\x02bc\x01\x02\0\0"].concat(),
            true,
        ),
        (12, &head, false),
    ]);
    assert_eq!(log.resets, [(0, 0x10e), (4, 0x10e)]);
    assert_eq!(log.reply(8, 200), b"ok");
    assert_eq!(log.reply(12, 200), b"ok");
    assert_eq!(log.stops, [(12, 0x100)]);
    assert_eq!((log.routes, log.calls), (4, 2));
}

#[test]
fn trailers() {
    let head = ask("POST", "/x", b"\xee\x54\x013");
    for end in [
        &b"\0\x02ab"[..],
        b"\0\x04abcd",
        b"\0\x03abc\x01\x03\0\0\xc1",
    ] {
        assert_eq!(
            common::play(&[(0, &head, false), (0, end, true)]).resets,
            [(0, 0x10e)]
        );
    }
    let data = b"\0\x03abc\x01\x02\0\0";
    for more in [&b"\0\0"[..], b"\x01\x02\0\0", b"\x05\0"] {
        assert_eq!(
            common::play(&[(0, &head, false), (0, data, false), (0, more, true)]).closed,
            Some(0x105)
        );
    }
    let log = common::play(&[
        (0, &head[..1], false),
        (0, &head[1..], false),
        (0, b"\0\0\0\x01a\x21\x01z\0\x02bc\x01\x06\0", false),
        (0, b"\0\x21x\x01y", true),
    ]);
    assert_eq!(log.reply(0, 200), b"abc");
}

#[test]
fn responses() {
    let log = common::play(&[
        (0, &ask("HEAD", "/", b""), true),
        (4, &ask("GET", "/ws", b""), true),
        (8, &ask("OPTIONS", "*", b""), true),
        (12, &ask("GET", "/big", b""), true),
    ]);
    assert!(log.reply(0, 200).is_empty());
    log.reply(4, 400);
    log.reply(8, 204);
    assert_eq!(log.reply(12, 200), &[42; 50000]);
}

#[test]
fn silent() {
    let body = ask("HEAD", "/x", JSON);
    let log = common::play(&[
        (0, &ask("HEAD", "/miss", b""), true),
        (4, &ask("HEAD", "/x", b"\xee\x54\x0213"), false),
        (8, &body, false),
        (8, b"\0\x0d1234567890123", true),
        (12, &ask("HEAD", "/", b""), false),
        (16, &body, false),
        (16, b"\0\x03abc", true),
    ]);
    for (id, status) in [(0, 404), (4, 413), (8, 413), (12, 415), (16, 200)] {
        assert!(log.reply(id, status).is_empty(), "{id}");
    }
}

#[test]
fn expect() {
    let expect = http3::Frame::field("expect", "100-continue");
    let head = ask("POST", "/x", &[JSON, &expect].concat());
    let log = common::play(&[(0, &head, false), (0, b"\0\x02{}", true)]);
    assert_eq!(log.reply(0, 200), b"{}");
    assert!(log.replies[0].starts_with(&[1, 4, 0, 0, 255, 0]));
}

fn told(mut log: common::Log) -> String {
    for reply in &mut log.replies {
        if let Some(at) = reply.windows(2).position(|pair| pair == [0x56, 29]) {
            reply.drain(at..at + 31);
        }
    }
    format!("{:?} {:?} {:?}", log.closed, log.resets, log.replies)
}

fn halves(id: u16, bytes: &[u8], fin: bool) {
    let whole = told(common::play(&[(id, bytes, fin), (4, GET, true)]));
    let mut ways: Vec<Vec<_>> = (1..bytes.len())
        .map(|cut| vec![&bytes[..cut], &bytes[cut..]])
        .collect();
    ways.push(bytes.chunks(1).collect());
    for way in ways {
        let last = way.len() - 1;
        let steps = way.iter().enumerate();
        let mut steps: Vec<_> = steps
            .map(|(at, &part)| (id, part, fin && at == last))
            .collect();
        steps.push((4, GET, true));
        assert_eq!(told(common::play(&steps)), whole, "{way:?}");
    }
}

#[test]
fn control() {
    for bytes in [
        &[0, 0, 0][..],
        &[0, 4, 0, 4, 0],
        &[0, 4, 2, 2, 0],
        &[0, 4, 6, 64, 64, 1, 64, 64, 1],
        &[0, 4, 0, 7, 1, 1, 7, 1, 2],
        &[0, 4, 0, 13, 1, 2, 13, 1, 1],
        &[0, 4, 2, 33, 1, 64, 33, 2, 5, 6, 13, 1, 5, 7, 1, 3],
        &[0, 4, 5, 6, 128, 0, 64, 1, 128, 15, 7, 0, 4, 0, 117, 61, 49],
        &[2, 32, 32],
        &[2, 32, 33],
        &[3, 64, 127, 128, 1],
        &[3, 127, 255, 255, 255, 255, 255, 255, 255, 255, 128],
    ] {
        halves(2, bytes, false);
    }
}

#[test]
fn bytes() {
    let post = ask("POST", "/x", b"\xee\x54\x013");
    for body in [
        &b"\0\x03abc"[..],
        b"\0\x02ab",
        b"\0\x04abcd",
        b"\0\x01a\x21\x02..\0\x02bc\x01\x06\0\0\x21x\x01y",
        b"\0\x03abc\x01\x03\0\0\xc1",
        b"\0\x03abc\x04\0",
    ] {
        halves(0, &[&post[..], body].concat(), true);
    }
    for bytes in [
        GET,
        &GET[..5],
        b"\x21\x03...\x01\x08\0\0\xd1\xd7\xc1\x50\x01a",
        b"\0\0",
        b"\x05\0",
        b"\x01\x03\0\0\xff",
        b"\x01\x09\0\0\xd1\xd1\xd7\xc1\x50\x01a",
    ] {
        halves(0, bytes, true);
    }
}

/// a body that is here needs no share of the pile; one that is not waits for it when two others have all
#[test]
fn piles() {
    use crate::common::Said;
    let head = [&ask("POST", "/pile", JSON)[..], b"\0\x03a"].concat();
    let long = post("/pile", 70_000, false);
    let rounds: [&[Said<'_>]; 4] = [
        &[(0, &head, false), (4, &head, false)],
        &[(8, &head, false), (12, &long, true)],
        &[(8, b"bc", true)],
        &[(0, b"bc", true)],
    ];
    let log = common::crowd(&rounds[..3]);
    assert_eq!(log.reply(8, 200), b"3");
    assert_eq!(log.closed, None);
    for at in [0, 1, 3] {
        assert_eq!(log.replies.get(at).map_or(0, Vec::len), 0, "{at}");
    }
    let log = common::crowd(&rounds);
    assert_eq!(log.reply(0, 200), b"3");
    assert_eq!(log.reply(8, 200), b"3");
    assert_eq!(log.reply(12, 200), b"70000");
}

/// a POST whose body has so many bytes, and whether its head says so
fn post(path: &str, size: usize, is_told: bool) -> Vec<u8> {
    use crate::common::sip::byte;
    let mut fields = JSON.to_vec();
    if is_told {
        fields.extend(http3::Frame::field("content-length", &size.to_string()));
    }
    let body: Vec<_> = (0..size).map(byte).collect();
    [ask("POST", path, &fields), http3::Frame::wire(0, &body)].concat()
}

/// whole requests on streams one behind the other
fn crowd(rounds: &[&[&[u8]]]) -> common::Log {
    let mut ids = (0..).step_by(4);
    let rounds: Vec<Vec<_>> = rounds
        .iter()
        .map(|round| {
            let steps = round.iter().zip(&mut ids);
            steps.map(|(bytes, id)| (id, *bytes, true)).collect()
        })
        .collect();
    let rounds: Vec<_> = rounds.iter().map(Vec::as_slice).collect();
    common::crowd(&rounds)
}

/// bodies that pass the pile together: who waits for his place holds nobody else up
#[test]
fn crowds() {
    for (count, size) in [(4, 5_000_000), (8, 2_000_000)] {
        let whole = post("/heap", size, true);
        let log = crowd(&[&vec![&whole[..]; count]]);
        for at in 0..count {
            assert_eq!(log.reply(4 * at, 200), size.to_string().as_bytes());
        }
    }
}

/// a body that waits for its share has all the time that the one before it needs up a slow road
#[test]
fn slow() {
    let whole = post("/heap", 5_000_000, true);
    let mut parts = whole.chunks(1_000_000);
    let first = parts.next().expect("a part");
    let one = [(0, first, false), (4, &whole[..], true)];
    let more: Vec<_> = parts
        .map(|part| [(0, part, part.len() < 1_000_000)])
        .collect();
    let mut rounds = vec![&one[..]];
    rounds.extend(more.iter().map(|part| &part[..]));
    let log = common::paced(9000, &rounds);
    assert_eq!(log.reply(0, 200), b"5000000");
    assert_eq!(log.reply(4, 200), b"5000000");
}

fn end(log: &common::Log, id: u64) -> u64 {
    let end = log.ended.iter().find(|end| end.0 == id);
    end.expect("an end").1
}

/// a page that waits keeps its body and the share of it, also when its peer has gone
#[test]
fn holds() {
    let whole = [("/hold/3000", 4_000_000), ("/heap", 4_000_000)];
    let [slow, next] = whole.map(|(path, size)| post(path, size, true));
    let log = common::crowd(&[&[(0, &slow, true), (4, &slow, true), (8, &next, true)]]);
    for id in [0, 4, 8] {
        assert_eq!(log.reply(id, 200), b"4000000", "{id}");
    }
    assert!(end(&log, 8) >= 3000, "{:?}", log.ended);
    let log = common::crowd(&[
        &[(0, &slow, true), (4, &slow, true)],
        &[(0, b"", false), (4, b"", false)],
        &[(8, &next, true)],
    ]);
    assert_eq!(log.reply(8, 200), b"4000000");
    assert!((2000..3100).contains(&end(&log, 8)), "{:?}", log.ended);
}

/// an answer that lends the body of its request keeps the share of it until it has gone
#[test]
fn echoes() {
    use crate::common::deaf;
    let [echo, next] = ["/echo", "/heap"].map(|path| post(path, 4_000_000, true));
    let log = deaf(
        &[0, 4],
        &[(0, &echo, true), (4, &echo, true), (8, &next, true)],
    );
    assert_eq!(log.reply(8, 200), b"4000000");
    assert!(end(&log, 8) >= 20_000, "{:?}", log.ended);
    for id in [0, 4] {
        assert_eq!(log.reply(id, 200), echo[echo.len() - 4_000_000..], "{id}");
    }
}

/// who stands an hour without a share is cut, also if he says a byte now and then
#[test]
fn patience() {
    let slow = post("/hold/7200000", 5_000_000, true);
    let body = post("/heap", 5_000_000, true);
    let (front, back) = body.split_at(1000);
    for (drips, count) in [(false, 70), (false, 73), (true, 70), (true, 73)] {
        let next = if drips { front } else { &body };
        let mut rounds = vec![vec![(0, &slow[..], true), (4, next, !drips)]];
        rounds.extend((0..count).map(|at| {
            let mut round = vec![(8 + 4 * at, GET, true)];
            if drips {
                round.push((4, &back[usize::from(at)..][..1], false));
            }
            round
        }));
        let rounds: Vec<_> = rounds.iter().map(Vec::as_slice).collect();
        let log = common::paced(50_000, &rounds);
        let resets: &[_] = if count == 73 { &[(4, 0x10c)] } else { &[] };
        assert_eq!(log.resets, resets, "{drips} {count}");
        assert_eq!(log.reply(4 + 4 * usize::from(count), 200), b"ok");
    }
}

/// a page that takes bodies of any length has them one behind the other
#[test]
fn endless() {
    let whole = [true, false].map(|is_told| post("/any", 300_000, is_told));
    let log = crowd(&[&[&whole[0], &whole[1], &whole[1], &whole[0]]]);
    for at in 0..4 {
        assert_eq!(log.reply(4 * at, 200), b"300000", "{at}");
    }
}

/// pages that rest over full windows leave room for whoever comes behind them
#[test]
fn rests() {
    let first = post("/heap", 5_900_000, true);
    let slow = [1_200_000, 65_000].map(|size| post("/sip/200000/1000/0", size, true));
    let quick = post("/sip/70000/0/0", 1_000_000, true);
    for count in [8, 90] {
        let slow: Vec<_> = (0..count)
            .map(|at| &slow[usize::from(at > 7)][..])
            .collect();
        let log = crowd(&[&[&first[..]; 2], &slow, &[GET, &quick]]);
        for at in 2..count + 2 {
            let want = if at < 10 { "1200000" } else { "65000" };
            assert_eq!(log.reply(4 * at, 200), want.as_bytes(), "{at}");
        }
        let took = |at| {
            let end = log.ended.iter().find(|end| end.0 == 4 * at as u64);
            end.expect("an end").1
        };
        let (get, more) = (count + 2, count + 3);
        assert_eq!(log.reply(4 * get, 200), b"ok");
        assert_eq!(log.reply(4 * more, 200), b"1000000");
        let took = [took(2), took(get), took(more)];
        assert!(
            took[0] > 3000 && took[1] < 50 && took[2] < 50,
            "{count} {took:?}"
        );
    }
}

/// a share is asked for when half a window has come, and goes back when all is read however long its page stays
#[test]
fn shares() {
    let slow = post("/sip/300000/1000/0/saw", 3_000_000, true);
    for (path, size, is_whole, is_kept) in [
        ("/sip/2000000/0/5000", 1_200_000, true, false),
        ("/sip/2000000/0/0", 30_000, false, false),
        ("/sip/2000000/0/0", 40_000, false, true),
        ("/sip/100000/900/0", 1_200_000, true, true),
    ] {
        let first = post(path, size, false);
        let first: Vec<_> = (0..8).map(|at| (4 * at, &first[..], is_whole)).collect();
        let log = common::crowd(&[&first, &[(32, &slow, true)]]);
        let saw = String::from_utf8(log.reply(32, 200)).expect("figures");
        let saw: u64 = saw.parse().expect("a number");
        assert_eq!(saw < 70_000, is_kept, "{path} {size}: {saw}");
    }
}

/// whoever sends whatever beside whom, each body comes whole and every page is answered
#[test]
fn mixes() {
    for seed in 0..30 {
        let mut dice = dope_test::Dice(seed);
        let count = 1 + dice.roll(20);
        let bodies: Vec<_> = (0..count)
            .map(|_| {
                let most = [10, 3000, 100_000, 2_000_000][dice.roll(4)];
                let (size, is_told) = (dice.roll(most), dice.roll(2) == 0);
                let path = match dice.roll(4) {
                    0 => "/pile".into(),
                    1 => "/heap".into(),
                    _ => format!(
                        "/sip/{}/{}/{}",
                        1 + dice.roll(300_000),
                        dice.roll(30),
                        dice.roll(30)
                    ),
                };
                (post(&path, size, is_told), size)
            })
            .collect();
        let steps: Vec<_> = bodies.iter().map(|body| &body.0[..]).collect();
        let (one, two) = steps.split_at(dice.roll(count));
        let log = crowd(&[one, two]);
        for (at, (_, size)) in bodies.iter().enumerate() {
            let said = log.reply(4 * at, 200);
            assert_eq!(said, size.to_string().as_bytes(), "{seed} {at}");
        }
    }
}
