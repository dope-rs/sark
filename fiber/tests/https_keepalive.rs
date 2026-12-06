pub mod common;

use std::net::SocketAddr;

use common::{
    client::runtime::sockets::{self, Receive as _},
    server::Plan,
    support::{self, Mode},
};

fn check_plain(bind: SocketAddr) -> Result<(), sockets::Error> {
    let mut client = sockets::Plain::connect(bind)?;
    for _ in 0..2 {
        client.request("/hello", bind)?;
        assert_eq!(client.response()?.parts(), (200, b"hello".as_slice()));
    }
    Ok(())
}

fn check_tls(bind: SocketAddr) -> Result<(), sockets::Error> {
    let mut client = sockets::Tls::connect(
        bind,
        support::KEYS.try_client([]).expect("TLS client config"),
    )?;
    let body = b"discard only decrypted bytes";
    let head = format!(
        "POST /hello HTTP/1.1\r\nHost: {bind}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    client.write(head.as_bytes())?;
    assert_eq!(client.response()?.parts(), (200, b"hello".as_slice()));
    let mut tail = body.to_vec();
    tail.extend_from_slice(format!("GET /hello HTTP/1.1\r\nHost: {bind}\r\n\r\n").as_bytes());
    client.write(&tail)?;
    assert_eq!(client.response()?.parts(), (200, b"hello".as_slice()));
    let chunks = 128;
    let head = format!(
        "POST /hello HTTP/1.1\r\nHost: {bind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        sockets::UPLOAD_CHUNK.len() * chunks
    );
    client.write(head.as_bytes())?;
    assert_eq!(client.response()?.parts(), (200, b"hello".as_slice()));
    for _ in 0..chunks {
        client.write(&sockets::UPLOAD_CHUNK)?;
    }
    assert!(matches!(
        client.response(),
        Err(sockets::Error::Closed { buffered: 0 })
    ));
    Ok(())
}

#[test]
fn https_streams_large_body() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.check(
        move |ready, listener| Mode::Tls.serve(plan.with_bound(listener), ready),
        |bind| {
            let mut client = sockets::Tls::connect(
                bind,
                support::KEYS.try_client([]).expect("TLS client config"),
            )?;
            client.request("/big", bind)?;
            let response = client.response()?;
            let (status, body) = response.parts();
            assert_eq!(status, 200);
            assert_eq!(body.len(), support::BIG_LEN);
            assert!(body.iter().all(|&byte| byte == b'x'));
            Ok::<_, sockets::Error>(())
        },
        |result| result.expect("TLS server execution"),
    )
    .expect("TLS streaming server")
    .expect("TLS large response");
}

#[test]
fn modes_reuse_connections() {
    for mode in [Mode::Plain, Mode::Tls] {
        let client = |bind| match mode {
            Mode::Plain => check_plain(bind),
            Mode::Tls => check_tls(bind),
        };
        let (pair, plan) = Plan::isolated().expect("isolated listener");
        pair.verify(
            move |ready| mode.serve(plan, ready),
            client,
            |result| result.expect("configured server execution"),
        )
        .expect("configured server")
        .expect("keepalive");
        let (pair, plan) = Plan::isolated().expect("isolated listener");
        pair.check(
            move |ready, listener| mode.serve(plan.with_bound(listener), ready),
            client,
            |result| result.expect("bound server execution"),
        )
        .expect("bound server")
        .expect("keepalive");
    }
}
