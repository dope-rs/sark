use sark_fiber::run;
use std::{io, net};

pub mod common;

/// values that are written as JSON, and bytes that are not
#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1)]
struct Lists;

#[derive(sark::Encode)]
struct Total {
    sum: u32,
}

#[sark::routes]
impl Lists {
    #[get("/words")]
    fn words() -> Vec<String> {
        vec!["a".into(), "b".into()]
    }

    #[get("/numbers")]
    fn numbers() -> [f64; 2] {
        [0.5, 2.0]
    }

    #[get("/some")]
    const SOME: &[Option<u32>] = &[Some(1), None];

    #[get("/sums")]
    fn sums(&self) -> sark::Result<Vec<Total>> {
        Ok(vec![Total { sum: 3 }])
    }

    #[get("/one")]
    fn total(&self) -> &Total {
        &Total { sum: 3 }
    }

    #[get("/bytes")]
    fn bytes() -> Vec<u8> {
        b"ab".to_vec()
    }
}

#[test]
fn lists() -> io::Result<()> {
    use crate::common::Door;
    let door = Door::open(Lists::run);
    let mut peer = door.dial()?;
    for (path, want) in [
        ("/words", r#"["a","b"]"#),
        ("/numbers", "[0.5,2]"),
        ("/some", "[1,null]"),
        ("/sums", r#"[{"sum":3}]"#),
        ("/one", r#"{"sum":3}"#),
        ("/bytes", "ab"),
    ] {
        use dope_test::http::Answer;
        let answer = Answer::ask(&mut peer, &format!("GET {path}"), "")?;
        answer.check(200, want.as_bytes());
    }
    Ok(())
}
