use crate::lane;
use std::io;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum End {
    Open,
    Shut,
    Refused,
}

#[derive(Debug)]
pub(super) struct Told {
    pub(super) answers: Vec<(u16, Option<String>)>,
    pub(super) end: End,
}

pub(super) enum Fault {
    More,
    Bad,
}

pub(super) type Read<T> = Result<T, Fault>;

#[derive(Default)]
pub(super) struct Head {
    pub(super) verb: String,
    pub(super) path: Vec<u8>,
    pub(super) query: Vec<u8>,
    pub(super) host: Vec<u8>,
    pub(super) names: Vec<(String, Vec<u8>)>,
    frame: Frame,
    is_last: bool,
    is_asked: bool,
}

#[derive(Default, PartialEq, Eq)]
enum Frame {
    #[default]
    None,
    Sized(u64),
    Chunks,
}

impl Head {
    /// is its body longer than so many bytes, as its lines tell
    fn is_over(&self, most: u64) -> bool {
        matches!(self.frame, Frame::Sized(size) if size > most)
    }
}

fn line(text: &mut &[u8]) -> Read<Vec<u8>> {
    let mut line = Vec::new();
    let mut at = 0;
    loop {
        match text.get(at) {
            None => return Err(Fault::More),
            Some(b'\r') => {
                return match text.get(at + 1) {
                    None => Err(Fault::More),
                    Some(b'\n') => {
                        *text = &text[at + 2..];
                        Ok(line)
                    }
                    Some(_) => Err(Fault::Bad),
                };
            }
            Some(0..=8 | 10..=31) => return Err(Fault::Bad),
            Some(byte) => line.push(*byte),
        }
        at += 1;
    }
}

fn is_token(text: &[u8]) -> bool {
    let is_right = |byte: &u8| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(byte);
    !text.is_empty() && text.iter().all(is_right)
}

fn is_uri(text: &[u8], more: &[u8]) -> bool {
    let mut at = 0;
    while at < text.len() {
        let byte = text[at];
        if byte == b'%' {
            let pair = text.get(at + 1..at + 3);
            if !pair.is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit)) {
                return false;
            }
            at += 3;
        } else if byte.is_ascii_alphanumeric()
            || b"-._~!$&'()*+,;=".contains(&byte)
            || more.contains(&byte)
        {
            at += 1;
        } else {
            return false;
        }
    }
    true
}

fn is_host(text: &[u8], is_whole: bool) -> bool {
    let Ok(text) = std::str::from_utf8(text) else {
        return false;
    };
    let (name, port) = match text.strip_prefix('[') {
        Some(rest) => {
            let Some((address, port)) = rest.split_once(']') else {
                return false;
            };
            use std::net::Ipv6Addr;
            if address.parse::<Ipv6Addr>().is_err() {
                return false;
            }
            ("v6", port)
        }
        None => text.split_at(text.find(':').unwrap_or(text.len())),
    };
    let is_port = match port.strip_prefix(':') {
        None => port.is_empty() && !is_whole,
        Some("") => !is_whole,
        Some(port) => {
            port.len() <= 5
                && port.bytes().all(|byte| byte.is_ascii_digit())
                && port.parse::<u16>().is_ok()
        }
    };
    !name.is_empty() && is_uri(name.as_bytes(), b"") && is_port
}

fn list(value: &[u8]) -> impl Iterator<Item = String> {
    let items = value.split(|byte| *byte == b',');
    items.map(|item| String::from_utf8_lossy(item.trim_ascii()).to_ascii_lowercase())
}

pub(super) fn head(text: &mut &[u8]) -> Read<Head> {
    let mut first = line(text)?;
    while first.is_empty() {
        first = line(text)?;
    }
    let mut lines = Vec::new();
    let mut fault = None;
    loop {
        match line(text) {
            Ok(line) if line.is_empty() => break,
            Ok(line) => lines.push(line),
            Err(bad) => {
                fault = Some(bad);
                break;
            }
        }
    }
    if let Some(fault) = fault {
        return Err(fault);
    }
    parse(&first, &lines).ok_or(Fault::Bad)
}

fn parse(first: &[u8], lines: &[Vec<u8>]) -> Option<Head> {
    let mut head = Head::default();
    let words: Vec<_> = first.split(|byte| *byte == b' ').collect();
    let [verb, target, version] = words[..] else {
        return None;
    };
    let is_old = match version {
        b"HTTP/1.0" => true,
        [b'H', b'T', b'T', b'P', b'/', b'1', b'.', b'1'..=b'9'] => false,
        _ => return None,
    };
    let verbs = [
        "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "CONNECT",
    ];
    head.verb = verbs
        .iter()
        .find(|known| known.as_bytes() == verb)?
        .to_string();
    let mut host = None;
    if head.verb == "CONNECT" {
        host = Some(target.to_vec()).filter(|host| is_host(host, true));
        host.as_ref()?;
    } else if target == b"*" && head.verb == "OPTIONS" {
        head.path = b"*".to_vec();
    } else {
        let mut rest = target.to_vec();
        if !target.starts_with(b"/") {
            let text = String::from_utf8(target.to_vec()).ok()?;
            let (scheme, tail) = text.split_once("://")?;
            if !["http", "https"].contains(&&*scheme.to_ascii_lowercase()) {
                return None;
            }
            let end = tail.find(['/', '?']).unwrap_or(tail.len());
            let (name, tail) = tail.split_at(end);
            if !is_host(name.as_bytes(), false) {
                return None;
            }
            host = Some(name.as_bytes().to_vec());
            rest = tail.as_bytes().to_vec();
            if !rest.starts_with(b"/") {
                rest.insert(0, b'/');
            }
        }
        let end = rest.iter().position(|byte| *byte == b'?');
        head.path = rest[..end.unwrap_or(rest.len())].to_vec();
        head.query = end.map_or(Vec::new(), |end| rest[end + 1..].to_vec());
        if !is_uri(&head.path, b":@/") || !is_uri(&head.query, b":@/?") {
            return None;
        }
    }
    for line in lines {
        let colon = line.iter().position(|byte| *byte == b':')?;
        if !is_token(&line[..colon]) {
            return None;
        }
        let name = String::from_utf8(line[..colon].to_vec()).ok()?;
        let value = line[colon + 1..].trim_ascii().to_vec();
        head.names.push((name.to_ascii_lowercase(), value));
    }
    let all = |name: &str| -> Vec<Vec<u8>> {
        let found = head.names.iter().filter(|(own, _)| own == name);
        found.map(|(_, value)| value.clone()).collect()
    };
    let hosts = all("host");
    let lengths = all("content-length");
    if hosts.len() > 1 || hosts.is_empty() && !is_old || lengths.len() > 1 {
        return None;
    }
    if !hosts.iter().all(|host| is_host(host, false)) {
        return None;
    }
    if [&b"/flow"[..], b"/hold"].contains(&&*head.path) && all("upgrade").len() > 1 {
        return None;
    }
    head.host = host.or(hosts.first().cloned()).unwrap_or_default();
    if let Some(length) = lengths.first() {
        if length.is_empty() || !length.iter().all(u8::is_ascii_digit) {
            return None;
        }
        let length: i64 = std::str::from_utf8(length).ok()?.parse().ok()?;
        head.frame = Frame::Sized(length as u64);
    }
    let codings = all("transfer-encoding");
    if !codings.is_empty() {
        let mut items = codings.iter().flat_map(|value| list(value));
        if is_old || lengths.len() == 1 || items.next()? != "chunked" || items.next().is_some() {
            return None;
        }
        head.frame = Frame::Chunks;
    }
    let mut links = Vec::new();
    for value in all("connection") {
        for item in list(&value) {
            if !item.is_empty() && !is_token(item.as_bytes()) {
                return None;
            }
            links.push(item);
        }
    }
    let has = |name: &str| links.iter().any(|item| item == name);
    head.is_last = has("close") || is_old && !has("keep-alive");
    if !is_old {
        for value in all("expect") {
            if !value.eq_ignore_ascii_case(b"100-continue") {
                return None;
            }
            head.is_asked = true;
        }
    }
    Some(head)
}

fn is_extended(mut text: &[u8]) -> bool {
    loop {
        if text.is_empty() {
            return true;
        }
        text = text.trim_ascii_start();
        let [b';', rest @ ..] = text else {
            return false;
        };
        text = rest.trim_ascii_start();
        let end = |text: &[u8]| {
            let stop = text.iter().position(|byte| !is_token(&[*byte]));
            stop.unwrap_or(text.len())
        };
        let size = end(text);
        if size == 0 {
            return false;
        }
        text = &text[size..];
        let [b'=', rest @ ..] = text.trim_ascii_start() else {
            continue;
        };
        text = rest.trim_ascii_start();
        if let [b'"', rest @ ..] = text {
            let mut at = 0;
            loop {
                match rest.get(at) {
                    None => return false,
                    Some(b'"') => break,
                    Some(b'\\') if rest.get(at + 1).is_none() => return false,
                    Some(b'\\') => at += 2,
                    Some(_) => at += 1,
                }
            }
            text = &rest[at + 1..];
        } else {
            let size = end(text);
            if size == 0 {
                return false;
            }
            text = &text[size..];
        }
    }
}

fn body(head: &Head, text: &mut &[u8], out: &mut Vec<u8>) -> Read<()> {
    match head.frame {
        Frame::None => return Ok(()),
        Frame::Sized(size) => {
            if size > text.len() as u64 {
                return Err(Fault::More);
            }
            let (body, rest) = text.split_at(size as usize);
            out.extend_from_slice(body);
            *text = rest;
            return Ok(());
        }
        Frame::Chunks => {}
    }
    loop {
        let line = line(text)?;
        let end = line.iter().position(|byte| !byte.is_ascii_hexdigit());
        let (size, more) = line.split_at(end.unwrap_or(line.len()));
        if size.is_empty() || more.contains(&127) || !is_extended(more) {
            return Err(Fault::Bad);
        }
        let size = std::str::from_utf8(size).expect("digits");
        let Ok(size) = i64::from_str_radix(size, 16) else {
            return Err(Fault::Bad);
        };
        let size = size as usize;
        if size == 0 {
            break;
        }
        if text.len() < size {
            return Err(Fault::More);
        }
        out.extend_from_slice(&text[..size]);
        *text = &text[size..];
        match text {
            [b'\r', b'\n', rest @ ..] => *text = rest,
            [] | [b'\r'] => return Err(Fault::More),
            _ => return Err(Fault::Bad),
        }
    }
    loop {
        let line = line(text)?;
        if line.is_empty() {
            return Ok(());
        }
        let colon = line.iter().position(|byte| *byte == b':');
        if !colon.is_some_and(|colon| is_token(&line[..colon])) {
            return Err(Fault::Bad);
        }
    }
}

fn form(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        out.push(match bytes[at] {
            b'+' => b' ',
            b'%' => {
                at += 2;
                u8::from_str_radix(&text[at - 1..at + 1], 16).expect("checked")
            }
            byte => byte,
        });
        at += 1;
    }
    out
}

pub(super) type Named<T> = Result<T, (u16, String)>;

fn number<T: std::str::FromStr>(value: &[u8], name: &str) -> Named<T> {
    let bad = |code| (code, format!("invalid {name}"));
    let text = std::str::from_utf8(value).map_err(|_| bad(400))?;
    text.parse().map_err(|_| bad(422))
}

pub(super) fn names(head: &Head) -> Named<String> {
    let query = String::from_utf8(head.query.clone()).expect("ascii");
    let ask = |name: &str| {
        let pairs = query.split('&').filter(|pair| !pair.is_empty());
        let mut pairs = pairs.map(|pair| pair.split_once('=').unwrap_or((pair, "")));
        let found = pairs.find(|(own, _)| form(own) == name.as_bytes());
        found.map(|(_, value)| form(value))
    };
    let n = ask("n").map_or(Ok(0), |value| number::<i64>(&value, "n"))?;
    let m = ask("m")
        .map(|value| number::<u8>(&value, "m"))
        .transpose()?;
    let one = |name: &str| {
        let mut found = head.names.iter().filter(|(own, _)| own == name);
        let first = found.next().map(|(_, value)| value.clone());
        match found.next() {
            Some(_) => Err((422, format!("invalid {name}"))),
            None => Ok(first),
        }
    };
    let name = one("x-name")?;
    let num = one("x-num")?;
    let num = num
        .map(|value| number::<u32>(&value, "x-num"))
        .transpose()?;
    let sixteen = one("a-name-of-sixtee")?;
    let more = one("a-name-of-seventeen-or-so")?;
    let long = one("a-name-that-is-longer-than-two-blocks-of-sixteen")?;
    let cookies = head.names.iter().filter(|(own, _)| own == "cookie");
    let mut crumbs = cookies.flat_map(|(_, value)| value.split(|byte| *byte == b';'));
    let sid = crumbs.find_map(|crumb| {
        let at = crumb.iter().position(|byte| *byte == b'=')?;
        let is_own = crumb[..at].trim_ascii() == b"sid";
        is_own.then(|| crumb[at + 1..].trim_ascii().to_vec())
    });
    let [name, sixteen, more, long, sid] = [name, sixteen, more, long, sid]
        .map(|value| value.map(|value| value.escape_ascii().to_string()));
    Ok(format!(
        "{n} {m:?} {name:?} {num:?} {sixteen:?} {more:?} {long:?} {sid:?}"
    ))
}

/// lines that the protocol knows, and names as long as one and two looks of sixteen letters
pub(super) const KNOWN: [&str; 19] = [
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "expect",
    "upgrade",
    "accept-encoding",
    "content-type",
    "cookie",
    "if-match",
    "if-none-match",
    "if-modified-since",
    "if-unmodified-since",
    "if-range",
    "range",
    "a-name-of-fifte",
    "a-name-of-sixtee",
    "a-name-of-thirty-one-letters-ab",
    "a-name-of-thirty-two-letters-abc",
];

pub(super) fn known(head: &Head, skips: &[&str]) -> String {
    let mut text = String::new();
    if !head.host.is_empty() {
        text = format!("host={} ", head.host.escape_ascii());
    }
    for name in &KNOWN[1..] {
        let found = head.names.iter().filter(|(own, _)| own == name);
        let found = found.filter(|_| !skips.contains(name));
        for (_, value) in found {
            text.push_str(&format!("{name}={} ", value.escape_ascii()));
        }
    }
    text
}

fn show(head: &Head, names: &str, body: &[u8]) -> String {
    let mut verb = head.verb.to_ascii_lowercase();
    verb[..1].make_ascii_uppercase();
    format!(
        "{verb} {} {} {} [{names}] {}",
        head.path.escape_ascii(),
        head.query.escape_ascii(),
        head.host.escape_ascii(),
        body.escape_ascii()
    )
}

impl Told {
    pub(super) fn read(text: &[u8]) -> Self {
        let mut answers = Vec::new();
        let mut text = text;
        let end = loop {
            let head = match head(&mut text) {
                Ok(head) => head,
                Err(Fault::More) => break End::Open,
                Err(Fault::Bad) => break End::Refused,
            };
            let has_body = !matches!(head.frame, Frame::None | Frame::Sized(0));
            let early = match &*head.path {
                b"/bare" => Some((200, show(&head, "", b""))),
                b"*" => Some((204, String::new())),
                b"/echo" | b"/names" | b"/known" | b"/every" | b"/flow" | b"/hold" | b"/alone"
                | b"/sent" => head.is_over(1 << 16).then(|| (413, String::new())),
                b"/small" | b"/few" => head.is_over(8).then(|| (413, String::new())),
                _ => Some((404, String::new())),
            };
            let is_early = early.is_some();
            let mut out = Vec::new();
            let mut rest = text;
            let read = body(&head, &mut rest, &mut out);
            text = rest;
            let (status, said) = if let Some(answer) = early {
                answer
            } else {
                match read {
                    _ if [&b"/small"[..], b"/few"].contains(&&*head.path) && out.len() > 8 => {
                        break End::Refused;
                    }
                    _ if out.len() > 1 << 16 => break End::Refused,
                    Err(Fault::More) => break End::Open,
                    Err(Fault::Bad) => break End::Refused,
                    Ok(()) if &*head.path == b"/names" => match names(&head) {
                        Ok(names) => (200, show(&head, &names, &out)),
                        Err(wrong) => wrong,
                    },
                    Ok(()) if [&b"/known"[..], b"/every"].contains(&&*head.path) => {
                        (200, show(&head, &known(&head, &[]), &out))
                    }
                    Ok(()) if [&b"/alone"[..], b"/few", b"/sent"].contains(&&*head.path) => {
                        (200, out.escape_ascii().to_string())
                    }
                    Ok(()) => (200, show(&head, "", &out)),
                }
            };
            let is_bare = head.verb == "HEAD";
            answers.push((status, (!is_bare).then_some(said)));
            let is_far = is_early && head.is_over(256 << 10);
            if head.is_last || is_far || head.is_asked && has_body && is_early {
                break End::Shut;
            }
            match read {
                Ok(()) => {}
                Err(Fault::More) => break End::Open,
                Err(Fault::Bad) => break End::Shut,
            }
        };
        Self { answers, end }
    }

    pub(super) fn check(&self, said: &lane::Said, text: &[u8]) {
        let from = text.escape_ascii();
        let mut rest = &*said.text;
        for (status, body) in &self.answers {
            let (code, text, tail) = answer(rest, body.is_none());
            assert_eq!(code, *status, "{from}\n{:?}", said.text);
            assert_eq!(text, body.as_deref().unwrap_or(""), "{from}");
            rest = tail;
        }
        let is_wrong = !rest.is_empty();
        if is_wrong {
            let (code, _, tail) = answer(rest, false);
            assert!(code >= 400 && tail.is_empty(), "{from}\n{rest:?}");
        }
        let is_right = match self.end {
            End::Open => true,
            End::Shut => !is_wrong,
            End::Refused => is_wrong,
        };
        assert!(is_right, "{:?} {from}\n{:?}", self.end, said.text);
    }
}

#[test]
fn lengths() -> io::Result<()> {
    use crate::ring::serve;
    use dope_test::Server;
    use std::io::Write as _;
    let mut peer = Server::reach(serve::<false>())?;
    for size in [100_000, 1_000_000] {
        use dope_test::http::Answer;
        let path = format!("/fill/{size} HTTP/1.1\r\nHost: a\r\n\r\n");
        peer.write_all(format!("HEAD {path}GET {path}").as_bytes())?;
        let head = Answer::read(&mut peer, true)?;
        let get = Answer::read(&mut peer, false)?;
        assert_eq!((get.status, get.body.len()), (200, size));
        assert_eq!(head.head.0, get.head.0);
    }
    Ok(())
}

fn answer(text: &str, is_bare: bool) -> (u16, &str, &str) {
    let Some((head, text)) = text.split_once("\r\n\r\n") else {
        panic!("no answer in {text:?}");
    };
    let code = head[9..12].parse().expect("status");
    let mut size = 0;
    for line in head.lines() {
        if let Some(value) = line.strip_prefix("content-length:") {
            size = value.trim().parse().expect("size");
        }
    }
    let size = if is_bare { 0 } else { size };
    let (body, rest) = text.split_at(size);
    (code, body, rest)
}
