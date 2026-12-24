use crate::{lane, rules};
use sark::{pack::rows, request};

const ROUNDS: usize = 20_000;

struct Author(dope_test::Dice);

impl Author {
    fn head(&mut self) -> (Vec<u8>, bool) {
        const VERBS: &[&str] = &["GET", "POST", "POST", "POST", "HEAD", "PUT", "OPTIONS"];
        const PATHS: &[&str] = &[
            "/bare",
            "/echo",
            "/echo",
            "/names",
            "/names",
            "/flow",
            "/hold",
            "/known",
            "/every",
            "/small",
            "/alone",
            "/alone",
            "/few",
            "/sent",
            "/none",
            "/names?n=5&m=7",
            "/names?m=7&n=5&n=6",
            "/names?%6e=5",
            "/names?n=%35&x=1",
            "/names?n=x",
            "/echo?a?b=/%20",
            "http://other:81/echo?x",
            "https://other/names",
            "HTTP://other",
            "http://other?n=1",
            "http://other:81/known",
            "https://other/every",
            "/echo%2f",
            "/flow?",
        ];
        const ODD: &[&str] = &[
            "GET * HTTP/1.1",
            "OPTIONS * HTTP/1.1",
            "CONNECT other:80 HTTP/1.1",
            "CONNECT other HTTP/1.1",
            "GET /echo",
            "GET  /echo HTTP/1.1",
            "GET /a#b HTTP/1.1",
            "GET /echo HTTP/1.1 ",
            "GET /echo HTTP/1.10",
            "GET /echo HTTP/2.0",
            "GET http:///echo HTTP/1.1",
            "TRACE / HTTP/1.1",
            "GET /%zz HTTP/1.1",
            "GET http://u@other/ HTTP/1.1",
            " GET / HTTP/1.1",
            "GET\t/ HTTP/1.1",
            "GET other/echo HTTP/1.1",
            "",
        ];
        const GOOD: &[&str] = &[
            "Content_Length: 3",
            "Content-Lengt: 9",
            "Content-Lengthx: 9",
            "Transfer_Encoding: chunked",
            "Transfer-Encodinh: chunked",
            "Connection: close",
            "connection: Keep-Alive",
            "Connection: keep-alive",
            "Connection: x, close",
            "Connection: content-length",
            "Expect: 100-continue",
            "Upgrade: h2c",
            "upgrade: x",
            "x-num: 7",
            "X-Num: 8",
            "x-num: seven",
            "x-nun: 7",
            "y-num: 7",
            "x-name: a",
            "X-Name: \tb\tc ",
            "x-nam: a",
            "X-Namf: a",
            "a-name-of-fifte: 1",
            "A-name-of-fiftf: 1",
            "a-name-of-sixteen: 1",
            "a-name-of-sixteem: 1",
            "A-Name-Of-Sixtee: 1",
            "A-Name-Of-Seventeen-Or-So: 2",
            "a-name-of-seventeen-or-sp: 2",
            "a-name-that-is-longer-than-two-blocks-of-sixteen: 3",
            "a-name-that-is-longer-than-two-blockz-of-sixteen: 4",
            "A-NAME-THAT-IS-LONGER-THAN-TWO-BLOCKS-OF-SIXTEEN: 5",
            "a-name-of-Thirty-One-letters-ab: 6",
            "a-name-of-thirty-one-letters-bb: 6",
            "a-name-of-thirty-two-letters-abC: 7",
            "b-name-of-thirty-two-letters-abc: 7",
            "a-name-of-thirty-two-letters-abcd: 7",
            "Cookie: sid=1; sid=2",
            "cookie: Sid=9; xsid=8;sid = 7",
            "Cookie: sidx=3",
            "Cookie: a=\"sid=4\"; sid=",
            "Cookies: sid=5",
            "Range: bytes=0-1",
            "if-range: \"a\"",
            "If-None-Match: \"a\", W/\"b\"",
            "If-Match: *",
            "If-Modified-Since: Tue, 22 Dec 2026 21:43:53 GMT",
            "If-Unmodified-Since: never",
            "Accept-Encoding: gzip;q=0.5, br",
            "Content-Type: application/json",
            "Accept: */*",
            "x: \u{e9}\u{7f}",
            "User-Agent: Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0",
        ];
        const BAD: &[&str] = &[
            "Host: other",
            "Host: a,b",
            "Content-Length: 3",
            "content-length: 3",
            "Content-Length: 3, 3",
            "Content-Length:\t03 ",
            "Content-Length: +3",
            "Content-Length: 0x3",
            "Content-Length: ",
            "Content-Length : 3",
            "Content-Length: 18446744073709551616",
            "Content-Length: 99999999999",
            "Transfer-Encoding: chunked",
            "transfer-encoding:\tChunked ",
            "Transfer-Encoding: chunked, chunked",
            "Transfer-Encoding: gzip, chunked",
            "Transfer-Encoding: chunked, gzip",
            "Transfer-Encoding: identity",
            "Transfer-Encoding: x",
            "Transfer-Encoding: chunked;a=b",
            "Transfer-Encoding:",
            "Transfer-Encoding\t: chunked",
            " Transfer-Encoding: chunked",
            "Transfer-Encoding: \u{b}chunked",
            "Transfer-Encoding: \"chunked\"",
            "X: a\rContent-Length: 9",
            "X: a\nContent-Length: 9",
            "X\0: a",
            "X: \0",
            ": x",
            "nothing",
            "Connection: a b",
            "Expect: 200",
        ];
        let is_odd = self.0.roll(12) == 0;
        let mut text = if is_odd {
            self.0.pick(ODD).to_owned()
        } else {
            let old = if self.0.roll(12) == 0 { "0" } else { "1" };
            format!("{} {} HTTP/1.{old}", self.0.pick(VERBS), self.0.pick(PATHS))
        };
        text.push_str("\r\n");
        let mut own = Vec::new();
        if self.0.roll(20) != 0 {
            own.push(self.0.pick(&[
                "Host: a",
                "Host: localhost:8080",
                "host: www.example.org",
                "HOST:  [::1]:80 ",
            ]));
        }
        for _ in 0..self.0.roll(4) {
            let lines = if self.0.roll(15) == 0 { BAD } else { GOOD };
            own.push(self.0.pick(lines));
        }
        let is_cut = self.0.roll(2) == 0;
        let mut size = String::new();
        if self.0.roll(5) != 0 {
            size = if is_cut {
                "Transfer-Encoding: chunked".into()
            } else {
                format!("Content-Length: {}", self.0.roll(40))
            };
            own.push(&size);
        }
        let last = own.len().saturating_sub(1);
        if last != 0 && self.0.roll(3) == 0 {
            let at = self.0.roll(own.len());
            own.swap(at, last);
        }
        for line in own {
            text.push_str(line);
            text.push_str(if self.0.roll(150) == 0 {
                self.0.pick(&["\n", "\r", "\r\r\n", "\r\n\r"])
            } else {
                "\r\n"
            });
        }
        drop(size);
        text.push_str("\r\n");
        (text.into_bytes(), is_cut)
    }

    fn body(&mut self, is_cut: bool, out: &mut Vec<u8>) {
        if !is_cut {
            let size = self.0.roll(40);
            out.extend((0..size).map(|at| b'a' + (at % 26) as u8));
            return;
        }
        for _ in 0..self.0.roll(4) {
            let size = 1 + self.0.roll(24);
            let more = if self.0.roll(20) == 0 {
                self.0.pick(&[
                    ";a=\"\r\n\"",
                    " ",
                    ";",
                    ";a=",
                    "\n",
                    "\t;a\u{e9}",
                    ";a b",
                    ";a=\"x",
                ])
            } else {
                self.0.pick(&[
                    "",
                    "",
                    "",
                    ";a",
                    " ; a = \"x\\\";y\" ;b=c",
                    "\t;a=b",
                    ";a=\"\u{e9}\"",
                ])
            };
            out.extend(format!("{}{size:x}{more}\r\n", self.0.pick(&["", "", "0", "000"])).bytes());
            out.extend((0..size).map(|at| b"01\r\nabc;"[at % 8]));
            let is_odd = self.0.roll(30) == 0;
            out.extend(
                self.0
                    .pick(if is_odd {
                        &["\n", "", "x\r\n"]
                    } else {
                        &["\r\n"]
                    })
                    .bytes(),
            );
        }
        let good = [
            "0\r\n\r\n",
            "000\r\n\r\n",
            "0;x\r\n\r\n",
            "0\r\nT: 1\r\nContent-Length: 5\r\n\r\n",
            "0\r\nTransfer-Encoding: chunked\r\nHost: b\r\n\r\n",
        ];
        let bad = [
            "0\r\nT : 1\r\n\r\n",
            "0\r\n T: 1\r\n\r\n",
            "0\r\nT: 1\n\r\n",
            "0\n\r\n",
            "0\r\n",
            "0x0\r\n\r\n",
            "-0\r\n\r\n",
            "00000000000000000\r\n\r\n",
            "",
        ];
        let is_odd = self.0.roll(12) == 0;
        out.extend(self.0.pick(if is_odd { &bad } else { &good }).bytes());
    }

    fn stream(&mut self) -> Vec<u8> {
        let mut text = Vec::new();
        for _ in 0..1 + self.0.roll(4) {
            if self.0.roll(15) == 0 {
                text.extend_from_slice(self.0.pick(&["\r\n", "\r\n\r\n", "\n", "\r"]).as_bytes());
            }
            let (head, is_cut) = self.head();
            text.extend(head);
            if self.0.roll(8) != 0 {
                self.body(is_cut, &mut text);
            }
        }
        if self.0.roll(5) == 0 {
            let at = self.0.roll(text.len());
            match self.0.roll(3) {
                0 => text[at] = self.0.roll(256) as u8,
                1 => drop(text.remove(at)),
                _ => text.truncate(at + 1),
            }
        }
        text
    }
}

#[test]
fn large() {
    let mut dice = dope_test::Dice(0x0246_8ace_1357_9bdf);
    let mut seen = [0; 3];
    for _ in 0..ROUNDS / 40 {
        let mut text = Vec::new();
        for _ in 0..2 {
            let path = dice.pick(&[
                "/echo", "/names", "/flow", "/hold", "/known", "/bare", "/none",
            ]);
            let most = if path == "/hold" { 3 } else { 4 };
            let pad = "x".repeat([1, 100, 8000, 16_200][dice.roll(most)]);
            let head = format!("POST {path} HTTP/1.1\r\nHost: a\r\nx: {pad}\r\n");
            text.extend(head.bytes());
            if dice.roll(3) == 0 {
                let size = dice.roll(70_000);
                text.extend(format!("Content-Length: {size}\r\n\r\n").bytes());
                text.extend((0..size).map(|at| b'a' + (at % 26) as u8));
                continue;
            }
            text.extend(b"Transfer-Encoding: chunked\r\n\r\n");
            for _ in 0..dice.roll(5) {
                let most = [20, 5000, 16_500, 40_000][dice.roll(4)];
                let size = 1 + dice.roll(most);
                let more = ["", ";a", &format!(";a={pad}")][dice.roll(3)].to_owned();
                text.extend(format!("{size:x}{more}\r\n").bytes());
                text.extend((0..size).map(|at| b"01\r\nabc;"[at % 8]));
                text.extend(b"\r\n");
            }
            text.extend(b"0\r\n");
            for _ in 0..dice.roll(3) {
                text.extend(format!("t: {pad}\r\n").bytes());
            }
            text.extend(b"\r\n");
        }
        same(&text, &mut seen, &[1000, 1448, 16_384]);
    }
    assert!(seen[0] > ROUNDS / 50 && seen[1] != 0, "{seen:?}");
}

#[test]
fn backs() {
    const LINES: [&str; 6] = [
        "",
        "Accept-Encoding: gzip\r\n",
        "Accept-Encoding: gzip, identity;q=0\r\n",
        "Expect: 100-continue\r\n",
        "Connection: close\r\n",
        "Connection: keep-alive\r\n",
    ];
    let mut dice = dope_test::Dice(0x0f1e_2d3c_4b5a_6978);
    let mut echoed = 0;
    for _ in 0..ROUNDS / 20 {
        let mut texts = [Vec::new(), Vec::new()];
        for _ in 0..1 + dice.roll(4) {
            let most = [40, 5000, 12_000, 20_000][dice.roll(4)];
            let size = dice.roll(most);
            let verb = ["POST", "POST", "POST", "HEAD"][dice.roll(4)];
            let query = ["", "", "", "?part"][dice.roll(4)];
            let old = ["1", "1", "1", "0"][dice.roll(4)];
            let line = LINES[dice.roll(LINES.len()).saturating_sub(dice.roll(4))];
            let is_sized = old == "0" || dice.roll(4) != 0;
            let from = dice.roll(26);
            let body = (from..from + size).map(|at| b'a' + (at % 26) as u8);
            for (text, path) in texts.iter_mut().zip(["back", "copy"]) {
                text.extend(
                    format!("{verb} /{path}{query} HTTP/1.{old}\r\nHost: a\r\n{line}").bytes(),
                );
                if is_sized {
                    text.extend(format!("Content-Length: {size}\r\n\r\n").bytes());
                    text.extend(body.clone());
                } else {
                    text.extend(
                        format!("Transfer-Encoding: chunked\r\n\r\n{:x}\r\n", size + 1).bytes(),
                    );
                    text.extend(body.clone());
                    text.extend(b".\r\n0\r\n\r\n");
                }
            }
        }
        let steps = [1 + dice.roll(20_000), 1 + dice.roll(3000)];
        let room = [16 << 10, 6000, 1500][dice.roll(3)];
        let [back, copy] = texts.map(|text| lane::Lane::with(room).run(&text, &steps));
        assert_eq!((&back.text, back.is_shut), (&copy.text, copy.is_shut));
        assert_eq!(copy.echoed, 0);
        echoed += back.echoed;
    }
    assert!(echoed > ROUNDS * 20, "{echoed}");
}

fn same(text: &[u8], seen: &mut [usize; 3], steps: &[usize]) {
    use crate::rules::End;
    let want = rules::Told::read(text);
    let whole = lane::Lane::new().run(text, &[text.len()]);
    want.check(&whole, text);
    assert!(whole.is_shut || want.end == End::Open);
    seen[0] += want.answers.len();
    seen[1] += usize::from(want.end == End::Refused);
    seen[2] += usize::from(want.end == End::Open);
    for step in steps {
        let split = lane::Lane::new().run(text, &[*step]);
        want.check(&split, text);
        if want.end != End::Open {
            assert_eq!(
                split.text,
                whole.text,
                "in pieces of {step}: {}",
                text.escape_ascii()
            );
        }
    }
}

#[test]
fn streams() {
    let mut author = Author(dope_test::Dice(0x2545_f491_4f6c_dd1d));
    let mut seen = [0; 3];
    for _ in 0..ROUNDS {
        same(&author.stream(), &mut seen, &[1, 2, 7, 16]);
    }
    let least = ROUNDS / 20;
    assert!(seen.iter().all(|count| *count > least), "{seen:?}");
}

#[test]
fn usual() {
    let heads = [
        ("", ""),
        ("Connection: keep-alive\r\n", ""),
        ("Content-Length: 3\r\n", "abc"),
        ("Connection: keep-alive\r\nContent-Length: 3\r\n", "abc"),
        ("Content-Length: 3\r\nConnection: keep-alive\r\n", "abc"),
        ("Transfer-Encoding: chunked\r\n", "3\r\nabc\r\n0\r\n\r\n"),
    ];
    let mut seen = [0; 3];
    for path in ["known", "every", "names", "echo", "alone", "few", "sent"] {
        for (lines, body) in heads {
            let text = format!("POST /{path} HTTP/1.1\r\nHost: a\r\n{lines}\r\n{body}");
            same(text.as_bytes(), &mut seen, &[1, 7]);
        }
    }
    assert_eq!(seen, [7 * heads.len(), 0, 7 * heads.len()]);
}

#[test]
fn borders() {
    let ask = "POST /hold HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n";
    let next = "\n0\r\n\r\nGET /bare HTTP/1.1\r\nHost: a\r\n\r\n";
    let sizes = [
        "ffffffffffffffff",
        "fffffffffffffffe",
        "ffffffffffffffd5",
        "ffffffffffffffd6",
        "ffffffffffffffd7",
        "8000000000000000",
        "7fffffffffffffff",
    ];
    for size in sizes {
        for held in ["\r", "ab\r"] {
            let text = format!("{ask}{:x}\r\n{held}\r\n{size}\r\n{next}", held.len());
            for step in [text.len(), 1, 7] {
                let said = lane::Lane::new().run(text.as_bytes(), &[step]);
                assert!(!said.text.contains("200 OK"), "{size} {step} {}", said.text);
            }
        }
    }
}

#[test]
fn cuts() {
    let mut author = Author(dope_test::Dice(0x9e37_79b9_7f4a_7c15));
    for _ in 0..ROUNDS / 200 {
        let text = author.stream();
        let want = rules::Told::read(&text);
        for cut in 1..text.len() {
            let split = lane::Lane::new().run(&text, &[cut, text.len()]);
            want.check(&split, &text);
        }
    }
}

fn row(text: &mut rows::Pad, open: &mut rows::Open<'_, '_>, name: &str, value: &[u8]) {
    use sark::pack::rows::Part;
    let label = text.label(Part::Plain(name.as_bytes())).expect("room");
    open.add(&text.row(label, Part::Plain(value)).expect("room"));
}

fn bare<'a>(head: &'a sark::head::Head<'a>) -> request::Request<'a> {
    use sark::request::Body;
    use std::cell::Cell;
    request::Request {
        head,
        body: Body::new(b""),
        peer: &None,
        link: None,
        room: Cell::new(usize::MAX),
    }
}

#[test]
fn wires() {
    use dope_test::Turn;
    const LINK: [&str; 5] = [
        "connection",
        "host",
        "transfer-encoding",
        "upgrade",
        "expect",
    ];
    let mut author = Author(dope_test::Dice(0x1357_9bdf_0246_8ace));
    let turn = Turn::new();
    let mut seen = [0; 2];
    for _ in 0..ROUNDS {
        use crate::{
            rules::names,
            shop::{Asks, told},
        };
        use dope_manifold::io::Seen;
        use dope_test::Clock;
        use sark::{
            Refusal, Spare,
            pack::rows::{Rows, Section, Tally},
        };
        let (text, _) = author.head();
        let Ok(head) = rules::head(&mut &*text) else {
            continue;
        };
        let media = head.names.iter().filter(|(name, _)| name == "content-type");
        let is_named = head.path == b"/names";
        let is_known = [&b"/known"[..], b"/every"].contains(&&*head.path)
            && head.names.iter().all(|(name, _)| name != "cookie");
        if !(is_named || is_known) || head.host.is_empty() || media.count() > 1 {
            continue;
        }
        let from = text.escape_ascii();
        let (mut pad, mut all) = (rows::Pad::default(), Rows::default());
        let text = &mut pad;
        let mut tally = Tally::default();
        let mut open = all.open(&mut tally);
        let path = [&*head.path, &head.query].join(&b"?"[..]);
        row(text, &mut open, ":method", head.verb.as_bytes());
        row(text, &mut open, ":scheme", b"https");
        row(text, &mut open, ":path", &path);
        row(text, &mut open, ":authority", &head.host);
        for (name, value) in &head.names {
            if name == "cookie" {
                for crumb in value.split(|byte| *byte == b';') {
                    row(text, &mut open, name, crumb.trim_ascii());
                }
            } else if !LINK.contains(&&**name) {
                row(text, &mut open, name, value);
            }
        }
        open.close(text).expect("room");
        let section = Section::new(&all, text, &tally);
        let Ok(sound) = section.sound() else {
            panic!("malformed: {from}");
        };
        let own = sound.head();
        let pass = turn.pass(Clock::tick(0));
        let site = &Seen::from(&pass);
        if is_known {
            use crate::{rules::known, shop::Told};
            let want = known(&head, &LINK);
            let near = sound.read::<Told>(own.target.query).concat();
            assert_eq!(near, want, "{from}");
            for all in [false, true] {
                use sark::header;
                let mut spare = Spare::new(0);
                let kept = sound.keep::<Told>(&mut spare, (&own, b""), (64, all), site);
                let kept = kept.expect("kept");
                assert_eq!(kept.head().read::<Told>().concat(), want, "kept: {from}");
                let lines = kept.head().lines.find(header!("host"));
                let host = lines.expect("one").map(|text| text.raw().to_vec());
                assert_eq!(host, all.then(|| head.host.clone()), "{from}");
            }
            continue;
        }
        let want = names(&head).map_err(|(code, _)| code);
        seen[usize::from(want.is_ok())] += 1;
        let code = |refusal: Refusal| refusal.status().code().get();
        let near = told(&bare(&own), sound.read::<Asks<'_>>(own.target.query)).map_err(code);
        assert_eq!(near, want, "{from}");
        for all in [false, true] {
            let mut spare = Spare::new(0);
            let kept = sound.keep::<Asks<'_>>(&mut spare, (&own, b""), (64, all), site);
            let kept = kept.expect("kept");
            let late = kept.head();
            assert_eq!(late.target, own.target);
            let host = own.host.filter(|_host| all);
            assert_eq!((late.verb, late.host), (own.verb, host));
            let far = told(&bare(&late), late.read::<Asks<'_>>()).map_err(code);
            assert_eq!(far, want, "kept: {from}");
        }
    }
    assert!(seen.iter().all(|count| *count > ROUNDS / 100), "{seen:?}");
}

#[test]
fn blanks() {
    let mut text = b"\r\n".repeat(20_000);
    text.extend(b"GET /bare HTTP/1.1\r\nHost: a\r\n\r\n");
    let whole = lane::Lane::new().run(&text, &[text.len()]);
    assert!(whole.text.starts_with("HTTP/1.1 200 "), "{}", whole.text);
    for step in [1, 2, 1000] {
        assert_eq!(lane::Lane::new().run(&text, &[step]), whole);
    }
}
