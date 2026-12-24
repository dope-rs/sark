use crate::common;
use dope_test::http3;

/// a status is said by its row of the static table, and in figures where it has none
#[test]
fn status() {
    use sark::pack::qpack::ROWS;
    let rows = ROWS.iter().enumerate();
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
    let heads = heads.map(|(code, _)| common::ask("GET", &format!("/as/{code}"), b""));
    let heads: Vec<_> = heads.collect();
    let steps = heads.iter().enumerate();
    let steps: Vec<_> = steps
        .map(|(at, head)| (4 * at as u16, &head[..], true))
        .collect();
    let log = common::play(&steps);
    for ((code, line), reply) in cases.iter().zip(&log.replies) {
        let head = http3::Frame::read(&mut &reply[..]).expect("a head");
        let want = [&[0, 0], &line[..], b"\x56\x1d"].concat();
        assert!(head.body.starts_with(&want), "{code}: {head:?}");
    }
    assert_eq!(log.replies.len(), cases.len());
}

/// an answer with these lines, each number in as few bytes as it takes; its date is that of `came`
fn said(came: &[u8], lines: &[&[u8]], body: &[u8], ends: &[u8]) -> Vec<u8> {
    let front = b"\0\0\xd9\x56\x1d";
    let at = came.windows(front.len()).position(|part| part == front);
    let date = &came[at.expect("a 200") + front.len()..][..29];
    let head = http3::Frame::wire(1, &[&front[..], date, &lines.concat()].concat());
    [head, http3::Frame::wire(0, body), ends.to_vec()].concat()
}

/// the line of a length, as short as it is
fn length(size: usize) -> Vec<u8> {
    let size = size.to_string();
    [&[0x54, size.len() as u8], size.as_bytes()].concat()
}

/// the answers to these paths, letter by letter, one after the other on their streams
fn answers(paths: &[String]) -> Vec<Vec<u8>> {
    let heads: Vec<_> = paths
        .iter()
        .map(|path| common::ask("GET", path, b""))
        .collect();
    let steps = heads.iter().enumerate();
    let steps: Vec<_> = steps
        .map(|(at, head)| (4 * at as u16, &head[..], true))
        .collect();
    let mut replies = Vec::new();
    for steps in steps.chunks(50) {
        let from = steps[0].0;
        let steps: Vec<_> = steps
            .iter()
            .map(|(id, head, fin)| (id - from, *head, *fin))
            .collect();
        replies.extend(common::play(&steps).replies);
    }
    replies
}

/// a length known before its body, one that is guessed, lines of the page, trailers: no number longer than it has to be
#[test]
fn shortest() {
    let text = [&b"\x5f\x1d\x19"[..], b"text/plain; charset=utf-8"].concat();
    let sizes = [
        0, 1, 9, 10, 63, 64, 99, 100, 999, 1000, 9999, 10_000, 16_383,
    ];
    let counts = [
        0, 1, 2, 3, 4, 15, 16, 20, 24, 25, 30, 249, 250, 2499, 2500, 4095, 4096, 5000,
    ];
    let lines = [0, 1, 6, 7, 18, 19, 20, 60, 126];
    let mut cases = Vec::new();
    for (kind, sizes) in [("text", &sizes[..]), ("list", &counts)] {
        for size in sizes {
            for line in lines {
                for ends in [0, 1, 2, 53, 54, 55, 120] {
                    for along in [0, 1, 12, 60] {
                        let count = [line, ends, along].iter().filter(|one| **one != 0).count();
                        if count < 2 || (line, ends) == (60, 54) {
                            cases.push((kind, *size, line, ends, along));
                        }
                    }
                }
            }
        }
    }
    let paths = cases.iter();
    let paths = paths.map(|(kind, size, line, ends, along)| {
        format!("/form/{kind}/{size}/{line}/{ends}/{along}")
    });
    let paths: Vec<_> = paths.collect();
    let pad = |name: &str, count: usize| match count {
        0 => Vec::new(),
        count => http3::Frame::field(name, &name[2..3].repeat(count)),
    };
    for ((case, path), came) in cases.iter().zip(&paths).zip(answers(&paths)) {
        let (kind, size, line, ends, along) = *case;
        let body = match kind {
            "text" => "t".repeat(size),
            _ => format!("[{}]", vec!["777"; size].join(",")),
        };
        let (kind, told) = match (kind, body.len()) {
            ("text", 0) => (&text[..], b"\xc4".to_vec()),
            ("text", size) => (&text[..], length(size)),
            (_, size) => (common::JSON, length(size)),
        };
        let ends = match ends {
            0 => Vec::new(),
            count => http3::Frame::wire(1, &[&[0, 0], &pad("x-pad", count)[..]].concat()),
        };
        let lines = [kind, &told, &pad("x-pad", line), &pad("x-along", along)];
        let want = said(&came, &lines, body.as_bytes(), &ends);
        assert!(came == want, "{path}: {:?}", &came[..came.len().min(140)]);
    }
}

/// a file tells its length in lines of its own, and what stands behind them says it all the same
#[test]
fn files() {
    let part = http3::Frame::field("range", "bytes=0-62");
    for size in [1, 62, 63, 64, 300, 4096, 4097, 20_000] {
        let path = format!("/file/{size}");
        let heads = [b"", &part[..]].map(|fields| common::ask("GET", &path, fields));
        let log = common::play(&[(0, &heads[0], true), (4, &heads[1], true)]);
        for (id, status, size) in [(0, 200, size), (4, 206, size.min(63))] {
            let body = vec![b'f'; size];
            assert_eq!(log.reply(id, status), body);
            let came = &log.replies[id / 4];
            assert!(came.ends_with(&http3::Frame::wire(0, &body)), "{path}");
        }
    }
}

/// a piece of an answer says how long it is in one byte below 64, in two from there on
#[test]
fn pieces() {
    use crate::common::paced;
    let log = paced(
        40,
        &[&[(
            0,
            &common::ask("GET", "/drip/1,63,64,65,300,2,63", b""),
            true,
        )]],
    );
    let came = &log.replies[0];
    let mut want = said(came, &[b"\x5f\x1d\x18application/octet-stream"], b"", b"");
    want.truncate(want.len() - 2);
    for size in [1, 63, 64, 65, 300, 2, 63] {
        want.extend(http3::Frame::wire(0, &vec![b'd'; size]));
    }
    assert_eq!(*came, want);
}

/// the head of an answer without its body tells the length that it would have
#[test]
fn heads() {
    for path in [
        "/form/text/64/0/0",
        "/form/list/20/0/0",
        "/form/list/30/19/0",
        "/form/list/0/0/0",
    ] {
        let both = [
            common::ask("GET", path, b""),
            common::ask("HEAD", path, b""),
        ];
        let log = common::play(&[(0, &both[0], true), (4, &both[1], true)]);
        let head = http3::Frame::read(&mut &log.replies[0][..]).expect("a head");
        assert_eq!(log.replies[1], http3::Frame::wire(1, &head.body), "{path}");
    }
}

/// a page whose text finds no place says so, called at once or behind a wait, and who asks next is answered
#[test]
fn busy() {
    let paths = [
        "/form/text/2000000/0/0",
        "/hold/5/2000000",
        "/form/text/3/0/0",
    ];
    let heads: Vec<_> = paths
        .iter()
        .map(|path| common::ask("POST", path, common::JSON))
        .collect();
    let steps: Vec<_> = (0..)
        .step_by(4)
        .zip(&heads)
        .map(|(id, head)| (id, &head[..], true))
        .collect();
    let rounds: Vec<_> = steps.chunks(1).collect();
    let log = common::poor(1 << 20, &rounds);
    log.reply(0, 503);
    log.reply(4, 503);
    assert_eq!(log.reply(8, 200), b"ttt");
    assert_eq!((log.closed, &log.resets[..]), (None, &[][..]));
    let log = common::play(&steps);
    assert_eq!(
        [0, 4].map(|id| log.reply(id, 200).len()),
        [2_000_000, 2_000_001]
    );
}

/// more requests at once than there are places: each is answered in its time or told to come again
#[test]
fn full() {
    let head = common::ask("POST", "/hold/40/0", common::JSON);
    let steps: Vec<_> = (0..40).map(|at| (4 * at, &head[..], true)).collect();
    let log = common::poor(64 << 10, &[&steps]);
    assert_eq!(log.closed, None);
    for at in 0..40 {
        match log.resets.iter().find(|(id, _)| *id == 4 * at as u64) {
            Some((_, code)) => assert_eq!(*code, 0x10b),
            None => drop(log.reply(4 * at, 200)),
        }
    }
    let late = log.ended.iter().filter(|(_, time)| *time > 80).count();
    assert!(late + log.resets.len() > 0, "{:?}", log.ended);
}
