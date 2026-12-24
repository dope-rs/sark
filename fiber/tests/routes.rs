use dope_test::http;
use sark::request;
use sark_fiber::run;
use std::{borrow, io, net, sync};

pub mod common;

const CODED: &str = "Content-Type: application/x-www-form-urlencoded\r\n";

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1)]
#[http(body = 8)]
struct Site;

#[derive(sark::Query)]
struct Sum {
    x: u32,
}

#[derive(sark::Form)]
struct Sent {
    x: u32,
}

#[sark::routes]
impl Site {
    #[get("/", "/index")]
    #[options("/")]
    const HOME: &str = "home";

    #[head("/index")]
    const HEAD: sark::Status = sark::Status::NO_CONTENT;

    #[route("/sum", methods = [GET, POST])]
    fn sum(&self, q: Sum, #[query(default = 2)] y: u32) -> u32 {
        q.x + y
    }

    #[put("/sum", limit = 2)]
    #[coding(Plain)]
    fn add(&self, #[body] n: u32, #[query(name = "x")] a: u32) -> u32 {
        n + a
    }

    #[patch("/sum")]
    fn json(&self, #[json] n: u32) -> u32 {
        n
    }

    #[post("/form")]
    fn form(&self, sent: Sent) -> u32 {
        sent.x
    }

    #[post("/fields", limit = 64)]
    fn fields(&self, #[form] name: String, #[form] age: Option<u8>) -> String {
        format!("{name} {age:?}")
    }

    #[post("/body")]
    fn size(&self, body: request::Body<'_>) -> usize {
        body.len()
    }

    #[get("/files/*tail")]
    fn all(&self, tail: String) -> String {
        tail
    }

    #[get("/files/:id/end")]
    fn file(&self, id: u32) -> u32 {
        id
    }

    #[get("/files/4/:name")]
    fn one(&self, name: borrow::Cow<'_, str>) -> String {
        name.into_owned()
    }

    #[delete("/drop/:_")]
    fn drop(&self, #[header("X-Id")] id: Option<u32>) -> u32 {
        id.unwrap_or(0)
    }

    #[sark::layer]
    fn check(
        &self,
        #[header("key")]
        #[status(sark::Status::UNAUTHORIZED)]
        key: u32,
    ) -> sark::Result<u32> {
        if key == 0 {
            return Err(sark::Status::FORBIDDEN.into());
        }
        Ok(key)
    }

    #[get("/check")]
    #[layer(Self::check)]
    fn user(&self, id: u32) -> u32 {
        id
    }

    async fn delay(&self) {
        use dope::timer::Span;
        use dope_fiber::time::sleep;
        sleep(Span::ms(1)).await;
    }

    #[get("/wait/:id/:name")]
    async fn wait(&self, name: borrow::Cow<'_, str>, id: u32) -> sark::Result<String> {
        self.delay().await;
        Ok(format!("{id}={name}"))
    }

    #[get("/later/:id")]
    async fn later(&self, id: u32) -> sark::Result<&str> {
        self.delay().await;
        if id == 0 {
            return Err(sark::Status::FORBIDDEN.into());
        }
        Ok(Self::HOME)
    }

    #[post("/borrow")]
    async fn parts<'a>(
        &self,
        #[query] q: borrow::Cow<'a, str>,
        #[header("value")] value: &[u8],
        #[body] n: &[u8],
    ) -> String {
        self.delay().await;
        format!("{q}={}", value.len() + n.len())
    }
}

static SITE: sync::LazyLock<common::Door> = sync::LazyLock::new(|| common::Door::open(Site::run));

fn ask(line: &str, fields: &str, body: &str) -> io::Result<http::Answer> {
    let peer = &mut SITE.dial()?;
    match body {
        "" => http::Answer::ask(peer, line, fields),
        _ => http::Answer::send(peer, line, fields, body.as_bytes()),
    }
}

#[test]
fn find() -> io::Result<()> {
    for (line, fields, body, status, want) in [
        ("GET /", "", "", 200, "home"),
        ("OPTIONS /", "", "", 200, "home"),
        ("HEAD /", "", "", 200, ""),
        ("HEAD /index", "", "", 204, ""),
        ("GET /no", "", "", 404, ""),
        ("POST /", "", "", 405, ""),
        ("GET /files/4/end", "", "", 200, "end"),
        ("GET /files/5/end", "", "", 200, "5"),
        ("GET /files/a/end", "", "", 422, "invalid id"),
        ("GET /files/4/a/b", "", "", 200, "4/a/b"),
        ("GET /files/4/a%20b", "", "", 200, "a b"),
        ("GET /sum?x=3", "", "", 200, "5"),
        ("POST /sum?x=3&y=4", "", "", 200, "7"),
        ("GET /sum?x=2&y=z", "", "", 422, "invalid y"),
        ("PUT /sum?x=2", "", "12", 200, "14"),
        ("PUT /sum?x=2", "", "123", 413, ""),
        ("PUT /sum?x=2", "", "a", 422, "invalid n"),
        (
            "PUT /sum?x=2",
            "Accept-Encoding: identity;q=0, gzip\r\n",
            "1",
            200,
            "3",
        ),
        ("GET /sum?x=3", "Accept-Encoding: *;q=0\r\n", "", 406, ""),
        ("PATCH /sum", "", "3", 415, ""),
        (
            "PATCH /sum",
            "Content-Type: application/json\r\n",
            "3",
            200,
            "3",
        ),
        (
            "PATCH /sum",
            "Content-Type: application/json\r\n",
            "!",
            400,
            "invalid body",
        ),
        ("POST /form", CODED, "x=7", 200, "7"),
        ("POST /form", "", "x=7", 415, ""),
        (
            "POST /fields",
            CODED,
            "age=7&name=a%20b",
            200,
            "a b Some(7)",
        ),
        ("POST /fields", CODED, "name=c", 200, "c None"),
        ("POST /fields", CODED, "age=7", 422, "invalid name"),
        ("POST /fields", CODED, "name=c&age=x", 422, "invalid age"),
        ("POST /body", "", "12345678", 200, "8"),
        ("POST /body", "", "123456789", 413, ""),
        ("DELETE /drop/x", "", "", 200, "0"),
        ("DELETE /drop/y", "X-ID: 8\r\n", "", 200, "8"),
        (
            "DELETE /drop/x",
            "X-ID: 1\r\nx-id: 2\r\n",
            "",
            422,
            "invalid x-id",
        ),
        ("GET /check", "", "", 401, ""),
        ("GET /check", "key: 0\r\n", "", 403, ""),
        ("GET /check", "key: 7\r\n", "", 200, "7"),
        ("GET /wait/x/a", "", "", 422, "invalid id"),
        ("GET /wait/1/a%20b", "", "", 200, "1=a b"),
        ("GET /wait/1/%ff", "", "", 400, "invalid name"),
        ("GET /later/1", "", "", 200, "home"),
        ("GET /later/0", "", "", 403, ""),
        (
            "POST /borrow?q=read",
            "Value: abc\r\n",
            "data",
            200,
            "read=7",
        ),
        ("CONNECT other:80", "", "", 404, ""),
    ] {
        let answer = ask(line, fields, body)?;
        let text = String::from_utf8_lossy(&answer.body);
        assert_eq!((answer.status, &text[..]), (status, want), "{line}");
        let allow = (status == 405).then_some("GET, HEAD, OPTIONS");
        assert_eq!(answer.head.field("allow"), allow, "{line}");
    }
    Ok(())
}
