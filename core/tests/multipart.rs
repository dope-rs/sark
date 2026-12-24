use sark::request::multipart;

const TYPE: &[u8] = b"multipart/form-data; boundary=XX";
const FORM: &[u8] = b"to be passed over\r\n--XX\r\n\
Content-Disposition: form-data; name=\"note\"\r\n\r\none\r\n\
--XX \t\r\ncontent-type: text/plain; charset=utf-8\r\n\
content-disposition: form-data; filename=\"a \\\"b\\\"; c\\d.txt\"; name=\"\xec\x9d\xb4\xeb\xa6\x84\"\r\n\
X-Other: kept\r\n\r\nab\r\n--X\r\ncd\r--XX\r\n-\r\n\r\n\
--XX\r\nContent-Disposition: form-data; name=empty\r\n\r\n\r\n--XX--\r\nand this";

type Seen = Vec<(multipart::Part, Vec<u8>)>;

fn part(name: &str, file: Option<&str>, media: Option<&str>) -> multipart::Part {
    multipart::Part {
        name: name.into(),
        file_name: file.map(Into::into),
        content_type: media.map(Into::into),
    }
}

fn read(form: &[u8], step: usize, reads: bool) -> Result<Option<Seen>, multipart::Broken> {
    let mut parts = multipart::Multipart::new(TYPE).expect("form");
    let (mut from, mut end) = (0, 0);
    let mut seen = Vec::new();
    loop {
        use sark::request::multipart::Next;
        let size = match parts.next(&form[from..end])? {
            Next::End => return Ok(Some(seen)),
            Next::Pass(size) => size,
            Next::Part(part, size) => {
                seen.push((part, Vec::new()));
                size
            }
            Next::More if end == form.len() => return Ok(None),
            Next::More => {
                end = form.len().min(end + step);
                continue;
            }
        };
        from += size;
        let Some((_, bytes)) = seen.last_mut().filter(|_seen| reads) else {
            continue;
        };
        loop {
            use sark::request::multipart::Piece;
            match parts.piece(&form[from..end]) {
                Piece::Bytes(size) => {
                    bytes.extend(&form[from..from + size]);
                    from += size;
                }
                Piece::End(size) => {
                    from += size;
                    break;
                }
                Piece::More if end == form.len() => return Ok(None),
                Piece::More => end = form.len().min(end + step),
            }
        }
    }
}

#[test]
fn form() {
    let name = "a \"b\"; c\\d.txt";
    let media = "text/plain; charset=utf-8";
    let want = [
        (part("note", None, None), b"one".to_vec()),
        (
            part("이름", Some(name), Some(media)),
            b"ab\r\n--X\r\ncd\r--XX\r\n-\r\n".to_vec(),
        ),
        (part("empty", None, None), Vec::new()),
    ];
    for step in 1..=FORM.len() {
        let seen = read(FORM, step, true).expect("form").expect("end");
        assert_eq!(seen, want, "{step}");
        let seen = read(FORM, step, false).expect("form").expect("end");
        let names: Vec<_> = seen.iter().map(|(part, _)| part.name.as_str()).collect();
        assert_eq!(names, ["note", "이름", "empty"], "nobody read them, {step}");
    }
}

#[test]
fn ends() {
    let whole = FORM.len() - b"\r\nand this".len();
    for end in 0..whole {
        assert_eq!(read(&FORM[..end], 7, true), Ok(None), "{end}");
    }
    assert!(read(&FORM[..whole], 7, true).expect("form").is_some());
}

#[test]
fn random() {
    const MARK: &[u8] = b"\r\n--XX";
    const WORDS: [&[u8]; 8] = [b"\r", b"\n", b"-", b"--", b"X", b"\r\n--X", b"--XX", b"a"];
    let mut state = 7u64;
    let mut next = |most: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % most
    };
    let mut parts = 0;
    for _ in 0..5000 {
        let mut form = Vec::new();
        let mut want = Vec::new();
        for at in 0..next(4) {
            let count = next(12);
            let words = (0..count).map(|_| WORDS[next(8) as usize]);
            let body = words.collect::<Vec<_>>().concat();
            let tail = [&body, MARK].concat();
            if tail.windows(6).position(|word| word == MARK) != Some(body.len()) {
                continue;
            }
            let name = at.to_string();
            let head = format!("\r\nContent-Disposition: form-data; name={name}\r\n\r\n");
            form.extend([MARK, head.as_bytes(), &body].concat());
            want.push((part(&name, None, None), body));
            parts += 1;
        }
        form.extend(b"\r\n--XX--");
        let step = 1 + next(40) as usize;
        assert_eq!(read(&form, step, true), Ok(Some(want)));
    }
    assert!(parts > 5000, "{parts}");
}

#[test]
fn broken() {
    let long = format!("--XX\r\nX: {}", "a".repeat(9000));
    let head = |text: &str| format!("--XX\r\nContent-Disposition: {text}\r\n\r\n");
    for (form, want) in [
        ("--XXY\r\n\r\n".into(), multipart::Broken::Boundary),
        ("--XX\r\n\r\n".into(), multipart::Broken::Name),
        ("--XX\r\nno colon\r\n\r\n".into(), multipart::Broken::Head),
        (long, multipart::Broken::Long),
        (head("form-data"), multipart::Broken::Name),
        (head("form-data; name=\"a"), multipart::Broken::Name),
        (head("attachment; name=a"), multipart::Broken::Head),
    ] {
        assert_eq!(read(form.as_bytes(), 1000, true), Err(want), "{form:.40}");
    }
    let bytes = b"--XX\r\nContent-Disposition: form-data; name=\xff\r\n\r\n";
    assert_eq!(read(bytes, 1000, true), Err(multipart::Broken::Text));
}

#[test]
fn media() {
    let is_form = |text: &str| multipart::Multipart::new(text.as_bytes()).is_some();
    assert!(is_form(
        "Multipart/Form-Data; charset=utf-8; Boundary=\"a b\""
    ));
    for text in [
        "multipart/form-data",
        "multipart/form-data; boundary=",
        "multipart/mixed; boundary=a",
        "application/json",
        &format!("multipart/form-data; boundary={}", "a".repeat(71)),
    ] {
        assert!(!is_form(text), "{text}");
    }
}
