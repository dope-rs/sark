use std::{io, net};

const GZIP: &[u8] = b"\x1f\x8b\x08\0\0\0\0\0\x02\xff\xcbH\xcd\xc9\xc9\x07\0\x86\xa6\x106\x05\0\0\0";
const LONG: &str = "the answer is longer than 16777216 bytes, `.limit(n)` takes more";
const HEAD: &str = "the head of the answer is longer than 16384 bytes";

type Seen<'a> = Result<(Option<&'a str>, usize), &'a str>;

/// what is asked for, by whose `accept-encoding`, and what the asker sees of it
const TABLE: &[(&str, Option<&str>, Seen<'_>)] = &[
    ("/size/1048576", None, Ok((None, 1_048_576))),
    ("/size/1048577", None, Ok((None, 1_048_577))),
    ("/open/1048577", None, Ok((None, 1_048_577))),
    ("/size/16777216", None, Ok((None, 16_777_216))),
    ("/open/16777216", None, Ok((None, 16_777_216))),
    ("/size/16777217", None, Err(LONG)),
    ("/open/16777217", None, Err(LONG)),
    ("/head/15000", None, Ok((None, 1))),
    ("/head/20000", None, Err(HEAD)),
    ("/coded/br", None, Ok((Some("br"), 25))),
    ("/coded/br", Some("br"), Ok((Some("br"), 25))),
    ("/coded/br", Some("gzip"), Ok((Some("br"), 25))),
    ("/coded/gzip", None, Ok((None, 5))),
    ("/coded/gzip", Some("br"), Ok((Some("gzip"), 25))),
    ("/coded/gzip", Some("gzip"), Ok((Some("gzip"), 25))),
    ("/coded/x-gzip", None, Ok((Some("x-gzip"), 25))),
    ("/coded/gzip,br", None, Ok((Some("gzip,br"), 25))),
    ("/coded/gzip,br", Some("br"), Ok((Some("gzip,br"), 25))),
    ("/coded/gzip,br", Some("gzip"), Ok((Some("gzip,br"), 25))),
    ("/twice/gzip", None, Ok((Some("gzip"), 25))),
];

struct Asker;

#[dope_fiber::service]
impl Asker {
    async fn serve(&mut self, client: client::Client) -> Vec<String> {
        let mut wrong = Vec::new();
        for &(path, asked, want) in TABLE {
            let text;
            let seen = match client.get(path).header("accept-encoding", asked).await {
                Ok(answer) => {
                    let size = answer.body.len();
                    let told = answer.header("content-length");
                    if told.is_some_and(|told| told != size.to_string()) {
                        wrong.push(format!("{path} {asked:?}: {told:?}, not {size}"));
                    }
                    Ok((answer.header("content-encoding"), size))
                }
                Err(error) => {
                    text = error.to_string();
                    let end = text.split_once(" attempt, the request was sent (");
                    Err(end.map_or(text.as_str(), |(_, why)| &why[..why.len() - 1]))
                }
            };
            if seen != want {
                wrong.push(format!("{path} {asked:?}: {seen:?}, not {want:?}"));
            }
        }
        let more = client.get("/size/16777217").limit(16_777_217).await;
        assert_eq!(more.expect("more").body.len(), 16_777_217);
        wrong
    }
}

/// says what a path asks for, on one connection until it ends
fn serve(mut peer: net::TcpStream) -> io::Result<()> {
    use std::io::Write as _;
    loop {
        use dope_test::http::Head;
        let Head(head) = Head::read(&mut peer)?;
        let mut words = head.split([' ', '/']).skip(2);
        let [kind, what] = [words.next(), words.next()].map(Option::unwrap_or_default);
        let size = what.parse().unwrap_or_default();
        let coding = format!("Content-Encoding: {what}\r\n");
        let (lines, body) = match kind {
            "coded" => (coding, GZIP.to_vec()),
            "twice" => (coding.repeat(2), GZIP.to_vec()),
            "head" => (format!("Fill: {}\r\n", "v".repeat(size)), vec![b'x']),
            _ => (String::new(), vec![b'x'; size]),
        };
        if kind == "open" {
            write!(peer, "HTTP/1.1 200 OK\r\n\r\n")?;
            return peer.write_all(&body);
        }
        let size = body.len();
        write!(
            peer,
            "HTTP/1.1 200 OK\r\n{lines}Content-Length: {size}\r\n\r\n"
        )?;
        peer.write_all(&body)?;
    }
}

/// the lines say what the body is, and the limit is his who asks
#[test]
fn table() -> io::Result<()> {
    use client::Config;
    use dope::native::Engine;
    use dope_fiber::Service as _;
    use dope_manifold::log::Stderr;
    use std::{net::TcpListener, thread::spawn};
    let door = TcpListener::bind(("127.0.0.1", 0))?;
    let origin = format!("http://{}", door.local_addr()?);
    spawn(move || {
        for peer in door.incoming().flatten() {
            drop(serve(peer));
        }
    });
    let config: Config = origin.parse().expect("origin");
    let wrong = Asker.run::<Engine, Stderr, 2>(&config).expect("asked");
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}
