use dope_test::http;
use sark::files;
use sark_fiber::run;
use std::{fs, io, net, path};

pub mod common;

const LIMIT: usize = 4 << 20;

struct Inputs {
    door: net::SocketAddr,
    root: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, h1 = inputs.door, workers = 1)]
struct Site {
    #[resource(from = inputs.root)]
    root: sark_fiber::Folder,
}

#[sark::routes]
impl Site {
    #[post("/files/*name", limit = LIMIT)]
    async fn store(
        &self,
        name: files::Name,
        mut upload: sark_fiber::Upload,
    ) -> sark::Result<String> {
        let (mut stage, mut size) = (self.root.stage(&name).await?, 0);
        while let Some(chunk) = upload.chunk().await? {
            size += chunk.len();
            stage.send(chunk).await?;
        }
        stage.finish().await?;
        Ok(size.to_string())
    }

    #[post("/forms/*name", limit = LIMIT)]
    async fn form(
        &self,
        name: files::Name,
        mut form: sark_fiber::Multipart,
    ) -> sark::Result<String> {
        use sark::Status;
        let mut field = form.next_field().await?.ok_or(Status::BAD_REQUEST)?;
        let mut stage = self.root.stage(&name).await?;
        while let Some(chunk) = field.chunk().await? {
            stage.send(chunk).await?;
        }
        stage.finish().await?;
        Ok("stored".to_owned())
    }

    #[get("/files/*name")]
    async fn load(&self, name: files::Name) -> sark::Result<sark_fiber::File> {
        self.root.open(&name).await
    }

    #[post("/made/:n")]
    async fn make(&self, n: i32) -> sark::Result<String> {
        let mut stage = self.root.stage(format!("sub/{n}")).await?;
        stage.send(b"made").await?;
        stage.finish().await?;
        Ok("made".to_owned())
    }

    #[get("/made/:n")]
    async fn made(&self, n: i32) -> sark::Result<sark_fiber::File> {
        self.root.open(format!("sub/{n}")).await
    }

    #[post("/out")]
    async fn leave(&self) -> sark::Result<String> {
        self.root.stage("sub/../../out").await?.finish().await?;
        Ok("out".to_owned())
    }

    #[get("/out")]
    async fn out(&self) -> sark::Result<sark_fiber::File> {
        self.root.open("../files/a").await
    }
}

fn names(root: &path::Path) -> io::Result<Vec<String>> {
    use std::fs::read_dir;
    let names = read_dir(root)?.map(|entry| {
        let name = entry?.file_name();
        Ok(name.into_string().expect("text"))
    });
    let mut names = names.collect::<io::Result<Vec<_>>>()?;
    names.sort();
    Ok(names)
}

fn head(peer: &mut net::TcpStream, path: &str, size: usize) -> io::Result<()> {
    use std::io::Write as _;
    let head = format!("POST {path} HTTP/1.1\r\nHost: a\r\nContent-Length: {size}\r\n\r\n");
    peer.write_all(head.as_bytes())
}

fn post(peer: &mut net::TcpStream, path: &str, body: &[u8]) -> io::Result<http::Answer> {
    http::Answer::send(peer, &format!("POST {path}"), "", body)
}

fn stored(site: &common::Door, root: &path::Path) -> io::Result<()> {
    let peer = &mut site.dial()?;
    http::Answer::ask(peer, "GET /files/a", "")?.check(404, b"");
    for (name, size) in [
        ("a", 0),
        ("b", 1),
        ("c", 65_535),
        ("d", 65_536),
        ("e", 65_537),
        ("sub/f", 3 << 20),
    ] {
        let body: Vec<_> = (0..size).map(|at| (at % 251) as u8).collect();
        let path = format!("/files/{name}");
        post(peer, &path, &body)?.check(200, size.to_string().as_bytes());
        assert!(fs::read(root.join(name))? == body, "{name}");
        let answer = http::Answer::ask(peer, &format!("GET {path}"), "")?;
        assert!(answer.status == 200 && answer.body == body, "{name}");
        let answer = post(peer, &path, b"again")?;
        assert_eq!(answer.status, 409, "{name} {:?}", answer.head);
        assert!(fs::read(root.join(name))? == body, "{name}");
    }
    for path in ["/files/none/a", "/files/.hidden", "/files/sub/../g", "/out"] {
        assert_eq!(post(peer, path, b"x")?.status, 404, "{path}");
    }
    http::Answer::ask(peer, "GET /out", "")?.check(404, b"");
    assert_eq!(names(root)?, ["a", "b", "c", "d", "e", "sub"]);
    post(peer, "/made/7", b"")?.check(200, b"made");
    http::Answer::ask(peer, "GET /made/7", "")?.check(200, b"made");
    assert_eq!(names(&root.join("sub"))?, ["7", "f"]);
    Ok(())
}

fn broken(site: &common::Door, root: &path::Path) -> io::Result<()> {
    use std::io::Write as _;
    let before = names(root)?;
    let mut peer = site.dial()?;
    head(&mut peer, "/files/half", 3 << 20)?;
    peer.write_all(&vec![1; 2 << 20])?;
    assert_eq!(names(root)?, before);
    drop(peer);
    let form = b"--XX\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\nhalf";
    let mut peer = site.dial()?;
    let kind = "Content-Type: multipart/form-data; boundary=XX\r\n";
    let answer = http::Answer::send(&mut peer, "POST /forms/half", kind, form)?;
    assert_eq!(answer.status, 400, "{:?}", answer.head);
    http::Answer::ask(&mut site.dial()?, "GET /files/half", "")?.check(404, b"");
    assert_eq!(names(root)?, before);
    Ok(())
}

fn both(site: &common::Door, root: &path::Path) -> io::Result<()> {
    use std::io::Write as _;
    let mut peers = [site.dial()?, site.dial()?];
    for (peer, byte) in peers.iter_mut().zip([1, 2]) {
        head(peer, "/files/both", 200_000)?;
        peer.write_all(&vec![byte; 100_000])?;
    }
    for (peer, byte) in peers.iter_mut().zip([1, 2]) {
        peer.write_all(&vec![byte; 100_000])?;
    }
    let mut codes = Vec::new();
    for peer in &mut peers {
        codes.push(http::Answer::read(peer, false)?.status);
    }
    codes.sort_unstable();
    assert_eq!(codes, [200, 409]);
    let text = fs::read(root.join("both"))?;
    assert_eq!(text.len(), 200_000);
    assert!(text.iter().all(|byte| *byte == text[0]));
    Ok(())
}

/// what is sent goes into the folder that stands there now, not into the one that was moved away
fn moved(site: &common::Door, root: &path::Path) -> io::Result<()> {
    use std::fs::{create_dir, rename};
    let peer = &mut site.dial()?;
    post(peer, "/files/sub/old", b"old")?.check(200, b"3");
    rename(root.join("sub"), root.join("away"))?;
    create_dir(root.join("sub"))?;
    post(peer, "/files/sub/new", b"new")?.check(200, b"3");
    assert_eq!(names(&root.join("sub"))?, ["new"]);
    http::Answer::ask(peer, "GET /files/sub/new", "")?.check(200, b"new");
    http::Answer::ask(peer, "GET /files/sub/old", "")?.check(404, b"");
    Ok(())
}

#[test]
fn stage() -> io::Result<()> {
    use dope_test::Dir;
    use std::fs::create_dir_all;
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "stage");
    let root = dir.join("files");
    create_dir_all(root.join("sub"))?;
    let own = root.clone();
    let site = common::Door::open(|door| Site::run(Inputs { door, root: own }));
    stored(&site, &root)?;
    broken(&site, &root)?;
    both(&site, &root)?;
    moved(&site, &root)
}
