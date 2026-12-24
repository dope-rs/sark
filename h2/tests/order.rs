pub mod common;

use dope_test::http2;
use std::{io, io::Write as _};

/// whatever the table of a peer holds and however long a head has to wait, it says what it should
#[test]
fn order() -> io::Result<()> {
    use dope_test::Dice;
    const PATHS: [&str; 13] = [
        "/ok",
        "/done",
        "/text",
        "/spill",
        "/big",
        "/fill?7",
        "/fill?300",
        "/fill?65535",
        "/list?1",
        "/list?900",
        "/break?200",
        "/break?500",
        "/bare?304",
    ];
    let address = common::serve::<8>();
    let mut dice = Dice(0x7541);
    use std::collections::BTreeMap;
    let mut first = BTreeMap::new();
    for _ in 0..20 {
        use std::collections::VecDeque;
        let mut peer = http2::Peer::dial(address)?;
        let mut table = common::table::Table::default();
        let mut named = VecDeque::from([4096]);
        peer.send(4, 0, 0, &[0, 4, 0, 16, 0, 0])?;
        peer.send(8, 0, 0, &0x4000_0000u32.to_be_bytes())?;
        let mut id = 1;
        for _ in 0..12 {
            let mut bytes = Vec::new();
            let mut asks = BTreeMap::new();
            for _ in 0..=dice.roll(9) {
                if dice.roll(6) == 0 {
                    let most = dice.pick(&[0u32, 40, 255, 256, 300, 1000, 4095, 4096, 8192]);
                    let row = [&[0, 1], &most.to_be_bytes()[..]].concat();
                    bytes.extend(http2::Peer::frame(4, 0, 0, &row));
                    named.push_back(most as usize);
                }
                let path = dice.pick(&PATHS);
                bytes.extend(http2::Peer::head(id, 2, path, b"", true));
                asks.insert(id, path);
                id += 2;
            }
            peer.0.write_all(&bytes)?;
            while !asks.is_empty() {
                let frame = common::table::Table::frame(&mut peer)?;
                let (kind, bits, id, body) = (frame.kind, frame.bits, frame.id, frame.body);
                match kind {
                    0 => {}
                    1 => {
                        let path = asks[&id];
                        let mut lines = table.read(&body);
                        for (name, value) in &mut lines {
                            if name == b"date" {
                                assert!(value.len() == 29 && value.ends_with(b" GMT"));
                                value.clear();
                            }
                        }
                        let is_end = lines[0].0 != b":status";
                        let known = first.entry((path, is_end)).or_insert_with(|| lines.clone());
                        assert_eq!(*known, lines, "{path}");
                    }
                    4 => table.most = named.pop_front().expect("a word of ours"),
                    kind => panic!("a frame of the kind {kind}"),
                }
                if kind < 2 && bits & 1 != 0 {
                    asks.remove(&id);
                }
            }
        }
    }
    let done = [(b"x-done".to_vec(), b"yes".to_vec())];
    assert_eq!(first[&("/done", true)], done);
    assert_eq!(first[&("/ok", false)].len(), 4);
    assert_eq!(first[&("/spill", false)].len(), 1504);
    Ok(())
}

/// a head that has begun goes to its end before the windows of those who wait for one
#[test]
fn pieces() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for id in (1..130).step_by(2) {
        use crate::common::ECHO;
        peer.send(1, 4, id, ECHO)?;
        for _ in 0..2 {
            peer.send(0, 0, id, &[1; 16384])?;
        }
        if id < 127 {
            peer.take(8, 0, id)?;
        }
    }
    peer.ping()?;
    let mut bytes = http2::Peer::frame(0, 1, 1, b"");
    let last = 141;
    for id in (131..=last).step_by(2) {
        bytes.extend(http2::Peer::head(id, 2, "/spill", b"", true));
    }
    peer.0.write_all(&bytes)?;
    let mut left = 2;
    while left != 0 {
        let frame = common::table::Table::frame(&mut peer)?;
        let is_open = (frame.kind, frame.id) == (8, 127);
        let is_last = (frame.kind, frame.bits, frame.id) == (0, 1, last);
        left -= u8::from(is_open || is_last);
    }
    Ok(())
}
