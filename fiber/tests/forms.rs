use dope_test::http;
use sark_fiber::run;
use std::{io, net, sync};

pub mod common;

const LIMIT: usize = 4 << 20;

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1)]
struct Site;

#[sark::routes]
impl Site {
    #[get("/")]
    const HOME: &str = "ok";

    #[post("/all", limit = LIMIT)]
    async fn all(mut form: sark_fiber::Multipart) -> sark::Result<String> {
        let mut said = String::new();
        while let Some(mut field) = form.next_field().await? {
            let (mut size, mut sum) = (0, 0);
            while let Some(chunk) = field.chunk().await? {
                size += chunk.len();
                sum += chunk.iter().copied().map(u64::from).sum::<u64>();
            }
            said += &format!(
                "{} {:?} {:?} {size} {sum}\n",
                field.name(),
                field.file_name(),
                field.content_type()
            );
        }
        Ok(said)
    }

    #[post("/second")]
    async fn second(mut form: sark_fiber::Multipart) -> sark::Result<String> {
        use sark::Status;
        form.next_field().await?;
        let second = form.next_field().await?.ok_or(Status::BAD_REQUEST)?;
        second.text().await
    }
}

fn body(file: &[u8]) -> Vec<u8> {
    [
        b"--XX\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\none\r\n",
        &b"--XX\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n"[..],
        b"Content-Type: text/plain\r\n\r\n",
        file,
        b"\r\n--XX--\r\n",
    ]
    .concat()
}

static SITE: sync::LazyLock<common::Door> = sync::LazyLock::new(|| common::Door::open(Site::run));

const FORM: &str = "multipart/form-data; boundary=XX";

fn post(
    peer: &mut net::TcpStream,
    path: &str,
    kind: &str,
    body: &[u8],
) -> io::Result<http::Answer> {
    let fields = format!("Content-Type: {kind}\r\n");
    http::Answer::send(peer, &format!("POST {path}"), &fields, body)
}

fn chunked(peer: &mut net::TcpStream, body: &[u8], step: usize) -> io::Result<http::Answer> {
    use std::io::Write as _;
    write!(
        peer,
        "POST /all HTTP/1.1\r\nHost: a\r\nContent-Type: {FORM}\r\nTransfer-Encoding: chunked\r\n\r\n"
    )?;
    peer.write_all(&http::Answer::chunks(body, step))?;
    http::Answer::read(peer, false)
}

/// what the page says to `file` as the second part
fn said(file: &[u8]) -> String {
    let sum: u64 = file.iter().copied().map(u64::from).sum();
    let size = file.len();
    format!("note None None 3 322\nfile Some(\"a.txt\") Some(\"text/plain\") {size} {sum}\n")
}

#[test]
fn cuts() -> io::Result<()> {
    let mut peer = SITE.dial()?;
    let file = b"two\r\n--X";
    let (form, want) = (body(file), said(file));
    post(&mut peer, "/all", FORM, &form)?.check(200, want.as_bytes());
    for step in 1..=form.len() {
        chunked(&mut peer, &form, step)?.check(200, want.as_bytes());
    }
    Ok(())
}

#[test]
fn large() -> io::Result<()> {
    let mut peer = SITE.dial()?;
    let file: Vec<_> = (0..3 << 20).map(|at: u32| (at % 251) as u8).collect();
    let (form, want) = (body(&file), said(&file));
    post(&mut peer, "/all", FORM, &form)?.check(200, want.as_bytes());
    chunked(&mut peer, &form, 60_000)?.check(200, want.as_bytes());
    Ok(())
}

#[test]
fn second() -> io::Result<()> {
    let mut peer = SITE.dial()?;
    let form = body("é".as_bytes());
    post(&mut peer, "/second", FORM, &form)?.check(200, "é".as_bytes());
    http::Answer::ask(&mut peer, "GET /", "")?.check(200, b"ok");
    Ok(())
}

/// a body that is wrong behind the part that the page is still reading
#[test]
fn behind() -> io::Result<()> {
    use std::{io::Write as _, net::Shutdown};
    let part = "--XX\r\nContent-Disposition: form-data; name=\"f\"\r\n\r\n";
    let next = "\n0\r\n\r\nGET / HTTP/1.1\r\nHost: a\r\n\r\n";
    let mut peer = SITE.dial()?;
    write!(
        peer,
        "POST /all HTTP/1.1\r\nHost: a\r\nContent-Type: {FORM}\r\nTransfer-Encoding: chunked\r\n\r\n\
         {:x}\r\n{part}\r\n1\r\n\r\r\nFFFFFFFFFFFFFFFF\r\n{next}",
        part.len()
    )?;
    peer.shutdown(Shutdown::Write)?;
    assert_eq!(http::Answer::last(peer)?.status, 400);
    Ok(())
}

#[test]
fn refused() -> io::Result<()> {
    let form = body(b"two");
    let half = &form[..form.len() - 9];
    assert_eq!(chunked(&mut SITE.dial()?, half, 5)?.status, 400);
    let twice = format!("{FORM}\r\ncontent-type: {FORM}");
    for (path, kind, body, status) in [
        ("/all", &twice[..], &form[..], 400),
        ("/all", FORM, half, 400),
        ("/all", FORM, b"--XX\r\n\r\n\r\n--XX--", 400),
        ("/second", FORM, &body(b"\xff"), 400),
        ("/all", "text/plain", &form, 415),
        ("/all", FORM, &body(&vec![0; LIMIT]), 413),
    ] {
        let answer = post(&mut SITE.dial()?, path, kind, body)?;
        assert_eq!(answer.status, status, "{:?}", answer.head);
    }
    Ok(())
}
