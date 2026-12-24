pub mod common;

use dope_test::http2;
use std::io;

fn heads() -> io::Result<()> {
    use crate::common::OK;
    let address = common::serve::<1001>(0);
    let mut block = [OK, &[64, 127, 161, 30]].concat();
    block.extend([b'n'; 4000]);
    block.extend([1, b'v']);
    block.extend([15, 47, 0].repeat(4));
    block.extend([0, 1, b'x', 255, 169, 69]);
    let few = b"\xff\xff\xff\xfb\xff\xff\xff\xef\xff\xff\xff\xbf\xff\xff\xfe";
    block.extend(few.repeat(600));
    let mut peers = Vec::with_capacity(1000);
    let first = dope_test::Resident::now()?;
    for _ in 0..1000 {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(1, 5, 1, &block)?;
        assert!(peer.take(1, 5, 1)?.starts_with(b"\x08\x03431"));
        peers.push(peer);
    }
    let more = first.since()? >> 10;
    assert!(more < 24_000, "{more} KiB");
    Ok(())
}

#[test]
fn rest() -> io::Result<()> {
    let address = common::serve::<1001>(0);
    let mut peers = Vec::with_capacity(1000);
    let first = dope_test::Resident::now()?;
    for _ in 0..1000 {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(
            1,
            5,
            1,
            b"\x82\x86\x41\x09localhost\x44\x03/ok\x7a\x0bMozilla/5.0\x53\x09text/html",
        )?;
        peer.answer(1, b"ok")?;
        peers.push(peer);
    }
    let more = first.since()? >> 10;
    assert!(more < 9_766, "{more} KiB");
    for mut peer in peers {
        peer.send(1, 5, 3, &[130, 134, 193, 192, 191, 190])?;
        peer.answer(3, b"ok")?;
    }
    heads()
}

#[test]
fn bye() -> io::Result<()> {
    use dope_test::Server;
    let address = common::serve::<1>(0);
    let mut peer = http2::Peer::dial(address)?;
    peer.get(17, "/ok")?;
    peer.answer(17, b"ok")?;
    let mut next = http2::Peer(Server::reach(address)?);
    assert_eq!(peer.take(7, 0, 0)?, [0, 0, 0, 17, 0, 0, 0, 0]);
    next.take(4, 0, 0)?;
    Ok(())
}
