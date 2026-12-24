pub mod common;

use dope_test::http2;
use std::{collections, io, sync::mpsc};

/// what each stream may send at first, and the share of a page that reads
const FREE: usize = 64 << 10;
const AHEAD: usize = 1 << 20;
/// the longest frame that we send
const FRAME: usize = 16_384;

/// what one stream may still send, and what it was given beside its first window
struct Load {
    credit: usize,
    more: Vec<usize>,
}

/// a peer that counts what it may send and never sends more; it reads all the while, also when its way is full
struct Peer {
    wire: http2::Peer,
    ear: mpsc::Receiver<http2::Frame>,
    all: usize,
    loads: collections::BTreeMap<u32, Load>,
    said: collections::VecDeque<http2::Frame>,
}

impl Peer {
    fn new() -> io::Result<Self> {
        use std::{sync::mpsc::channel, thread::spawn};
        let mut wire = http2::Peer::dial(common::serve::<4>())?;
        let wide = 0x3000_0000u32.to_be_bytes();
        wire.send(8, 0, 0, &wide)?;
        wire.send(4, 0, 0, &[&[0, 4], &wide[..]].concat())?;
        wire.take(4, 1, 0)?;
        let mut other = http2::Peer(wire.0.try_clone()?);
        let (said, ear) = channel();
        spawn(move || while other.read().is_ok_and(|frame| said.send(frame).is_ok()) {});
        Ok(Self {
            wire,
            ear,
            all: 8 << 20,
            loads: collections::BTreeMap::new(),
            said: collections::VecDeque::new(),
        })
    }

    fn open(&mut self, id: u32, path: &str, told: Option<usize>) -> io::Result<()> {
        use std::io::Write as _;
        let mut fields = Vec::new();
        if let Some(told) = told {
            let told = told.to_string();
            fields.extend([0x0f, 0x0d, told.len() as u8]);
            fields.extend(told.as_bytes());
        }
        let load = Load {
            credit: FREE,
            more: Vec::new(),
        };
        self.loads.insert(id, load);
        let head = http2::Peer::head(id, 3, path, &fields, false);
        self.wire.0.write_all(&head)
    }

    /// the next frame that is no window
    fn hear(&mut self) -> io::Result<http2::Frame> {
        loop {
            if let Some(frame) = self.said.pop_front() {
                return Ok(frame);
            }
            self.step()?;
        }
    }

    /// one frame more
    fn step(&mut self) -> io::Result<()> {
        use std::io::Error;
        let frame = self.ear.recv().map_err(Error::other)?;
        assert!(!matches!(frame.kind, 3 | 7), "{frame:?}");
        if frame.kind != 8 {
            self.said.push_back(frame);
            return Ok(());
        }
        let more = u32::from_be_bytes(frame.body.as_slice().try_into().expect("a window")) as usize;
        assert_ne!(more, 0);
        if frame.id == 0 {
            self.all += more;
        } else {
            let load = self.loads.get_mut(&frame.id).expect("a stream of ours");
            load.credit += more;
            load.more.push(more);
            assert!(load.credit <= AHEAD, "{} behind {more}", load.credit);
        }
        Ok(())
    }

    fn credit(&self, id: u32) -> usize {
        self.loads[&id].credit.min(self.all)
    }

    fn more(&self, id: u32) -> &[usize] {
        &self.loads[&id].more
    }

    /// as much of a body as may go in one frame, with its end if that is all
    fn send(&mut self, id: u32, left: usize) -> io::Result<usize> {
        let size = self.credit(id).min(left).min(FRAME);
        self.wire
            .send(0, u8::from(size == left), id, &vec![7; size])?;
        self.all -= size;
        self.loads.get_mut(&id).expect("a stream").credit -= size;
        Ok(size)
    }

    /// one piece of a body that goes on
    fn drop(&mut self, id: u32, size: usize) -> io::Result<()> {
        assert!(self.credit(id) >= size);
        self.wire.send(0, 0, id, &vec![7; size])?;
        self.all -= size;
        self.loads.get_mut(&id).expect("a stream").credit -= size;
        Ok(())
    }

    /// a whole body, by what may go
    fn pour(&mut self, id: u32, mut left: usize) -> io::Result<()> {
        loop {
            left -= self.send(id, left)?;
            if left == 0 {
                return Ok(());
            }
            while self.credit(id) == 0 {
                self.step()?;
            }
        }
    }

    /// a body without its end until nothing more may go, and how much that was
    fn fill(&mut self, id: u32) -> io::Result<usize> {
        let mut sent = 0;
        while self.credit(id) != 0 {
            sent += self.send(id, usize::MAX)?;
            if self.credit(id) == 0 {
                self.ping()?;
            }
        }
        Ok(sent)
    }

    /// the text of an answer that comes in one frame
    fn text(&mut self, id: u32) -> io::Result<String> {
        let head = self.hear()?;
        assert_eq!((head.kind, head.id), (1, id), "{head:?}");
        let body = self.hear()?;
        assert_eq!((body.kind, body.bits, body.id), (0, 1, id), "{body:?}");
        Ok(String::from_utf8(body.body).expect("a text"))
    }

    /// what all pages that read by drops have read, and by how much they go on
    fn drip(&mut self, id: u32, size: u16) -> io::Result<usize> {
        self.wire.get(id, &format!("/drip?{size}"))?;
        Ok(self.text(id)?.parse().expect("a number"))
    }

    fn ping(&mut self) -> io::Result<()> {
        self.wire.send(6, 0, 0, b"barrier!")?;
        let frame = self.hear()?;
        assert_eq!((frame.kind, frame.bits), (6, 1), "{frame:?}");
        Ok(())
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        use std::net::Shutdown;
        let _ = self.wire.0.shutdown(Shutdown::Both);
    }
}

/// who keeps up gets a megabyte once half of its first window is gone, and then half of it at a time
#[test]
fn pours() -> io::Result<()> {
    const SIZE: usize = 10_000_000;
    let mut peer = Peer::new()?;
    for (id, told) in [(1, Some(SIZE)), (3, None)] {
        peer.open(id, "/pour", told)?;
        peer.pour(id, SIZE)?;
        assert_eq!(peer.text(id)?, SIZE.to_string());
        let more = peer.more(id);
        assert!((AHEAD - FREE / 2..=AHEAD).contains(&more[0]), "{more:?}");
        assert!(more.len() <= 20, "{} windows: {more:?}", more.len());
    }
    for (id, told) in [
        (5, 40_000),
        (7, FREE),
        (9, FREE + 1),
        (11, 300_000),
        (13, AHEAD),
    ] {
        peer.open(id, "/pour", Some(told))?;
        peer.pour(id, told)?;
        assert_eq!(peer.text(id)?, told.to_string());
        let more = peer.more(id);
        let all: usize = more.iter().sum();
        assert_eq!(all, told.saturating_sub(FREE), "{more:?}");
        assert!(more.len() <= 1, "{more:?}");
    }
    Ok(())
}

/// who reads slowly has no more than its share lying here or on its way, and hears of more by halves
#[test]
fn slow() -> io::Result<()> {
    let mut peer = Peer::new()?;
    peer.open(1, "/pour?drip", None)?;
    let mut sent = peer.fill(1)?;
    assert_eq!((sent, peer.more(1).len()), (AHEAD, 1));
    let mut id = 3;
    for drip in [1000, 20_000, 60_000, 333] {
        peer.drip(id, drip)?;
        while peer.credit(1) == 0 {
            peer.step()?;
        }
        let read = peer.drip(id + 2, 0)?;
        id += 4;
        let load = &peer.loads[&1];
        assert!(sent + load.credit - read <= AHEAD, "{sent} {read}");
        assert!(load.more[1..].iter().all(|more| *more >= AHEAD / 2));
        sent += peer.fill(1)?;
    }
    peer.drip(id, u16::MAX)?;
    peer.wire.send(0, 1, 1, b"")?;
    assert_eq!(peer.text(1)?, sent.to_string());
    Ok(())
}

/// eight who read slowly have all shares of those who read: a ninth goes on with its window, a whole body is not held up
#[test]
fn eight() -> io::Result<()> {
    let mut peer = Peer::new()?;
    for id in (1..=15).step_by(2) {
        peer.open(id, "/pour?drip", None)?;
        assert_eq!(peer.fill(id)?, AHEAD);
    }
    let size = 1_000_000;
    peer.open(17, "/pour", Some(size))?;
    peer.pour(17, size)?;
    assert_eq!(peer.text(17)?, size.to_string());
    assert!(peer.more(17).iter().all(|more| *more <= FREE));
    let size = 100_000;
    peer.open(19, "/keep", Some(size))?;
    peer.pour(19, size)?;
    assert_eq!(peer.more(19), [size - FREE]);
    while peer.hear()?.bits & 1 == 0 {}
    peer.wire.send(0, 1, 1, b"")?;
    peer.wire.get(21, &format!("/drip?{}", u16::MAX))?;
    let mut over = 0;
    while over < 2 {
        over += u32::from(peer.hear()?.bits & 1 != 0 && peer.said.is_empty());
    }
    peer.open(23, "/pour", None)?;
    peer.pour(23, 3 * AHEAD)?;
    assert!(peer.more(23)[0] > AHEAD - FREE, "a share came home");
    Ok(())
}

/// who says nothing holds nothing: beside eight silent calls a ninth gets its share, and so does a whole body
#[test]
fn silent() -> io::Result<()> {
    let mut peer = Peer::new()?;
    for id in (1..=15).step_by(2) {
        peer.open(id, "/pour", None)?;
        peer.wire.send(0, 0, id, b"hello")?;
    }
    let size = 3_000_000;
    peer.open(17, "/pour", None)?;
    peer.pour(17, size)?;
    assert_eq!(peer.text(17)?, size.to_string());
    assert!(peer.more(17).len() <= 6, "{:?}", peer.more(17));
    peer.open(19, "/keep", Some(100_000))?;
    peer.pour(19, 100_000)?;
    assert_eq!(peer.more(19), [100_000 - FREE]);
    while peer.hear()?.bits & 1 == 0 {}
    peer.ping()
}

/// a body that has stood for its share has all of its time once it gets it, also when others are looked at just then
#[test]
fn stood() -> io::Result<()> {
    use std::{thread::sleep, time::Duration};
    const SIZE: usize = 128 << 10;
    const PART: usize = 40_000;
    let mut peer = Peer::new()?;
    let ids: Vec<u32> = (1..).step_by(2).take((8 << 20) / SIZE).collect();
    for id in &ids {
        peer.open(*id, "/keep", Some(SIZE))?;
        for size in [FRAME, FRAME, PART - 2 * FRAME] {
            peer.drop(*id, size)?;
        }
    }
    let last = 2 * ids.len() as u32 + 1;
    peer.open(last, "/keep", Some(100_000))?;
    peer.fill(last)?;
    // the second is quiet for so long that the server looks at all of them right behind the share
    for (pause, some) in [
        (550, &ids[..]),
        (1100, &ids[2..]),
        (1100, &ids[2..]),
        (350, &ids[..2]),
    ] {
        sleep(Duration::from_millis(pause));
        for id in some {
            peer.drop(*id, 1)?;
        }
    }
    assert_eq!(peer.more(last), []);
    peer.pour(ids[0], SIZE - PART - 2)?;
    while peer.credit(last) == 0 {
        peer.step()?;
    }
    sleep(Duration::from_millis(600));
    peer.pour(last, 100_000 - FREE)?;
    while peer.hear()?.id != last {}
    Ok(())
}

/// messages that came together are read together, and answered so
#[test]
fn ten() -> io::Result<()> {
    use std::io::Write as _;
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let parts: Vec<Vec<u8>> = (0..10).map(|n| vec![b'a' + n; 1 + n as usize]).collect();
    for (id, is_last) in [(1, false), (3, true)] {
        let head = http2::Peer::head(id, 3, "/flow", b"", false);
        peer.0.write_all(&head)?;
        peer.take(1, 4, id)?;
        let mut bytes = Vec::new();
        for (at, part) in parts.iter().enumerate() {
            let bits = u8::from(is_last && at + 1 == parts.len());
            bytes.extend(http2::Peer::frame(0, bits, id, part));
        }
        peer.0.write_all(&bytes)?;
        assert_eq!(peer.take(0, 0, id)?, parts.concat());
        if !is_last {
            peer.send(0, 1, id, b"")?;
        }
        assert!(peer.take(0, 1, id)?.is_empty());
    }
    peer.ping()
}

/// in whatever order it is asked and read, nobody waits for credit for ever, and all have what they may
#[test]
fn turns() -> io::Result<()> {
    for seed in 1..=60 {
        use dope_test::Dice;
        use std::collections::BTreeSet;
        let mut dice = Dice(seed * 0x9e37_79b9);
        let mut peer = Peer::new()?;
        let mut loads: Vec<(u32, usize)> = Vec::new();
        let (mut id, mut opened, mut drip) = (1, 0, 0);
        while opened < 16 || !loads.is_empty() {
            if loads.is_empty() || opened < 16 && dice.roll(8) == 0 && loads.len() < 10 {
                let (path, size) = if dice.roll(4) == 0 {
                    let sizes = [1, 40_000, FREE, FREE + 1, 100_000, 128 << 10];
                    ("/keep", dice.pick(&sizes))
                } else {
                    let sizes = [0, 1, FREE, FREE + 1, 700_000, AHEAD, AHEAD + 1, 1_300_000];
                    (
                        dice.pick(&["/pour", "/pour", "/pour?drip"]),
                        dice.pick(&sizes),
                    )
                };
                peer.open(id, path, (dice.roll(2) == 0).then_some(size))?;
                loads.push((id, size));
                opened += 1;
                id += 2;
                continue;
            }
            let mut ways = loads.iter();
            if ways.all(|(id, left)| *left != 0 && peer.credit(*id) == 0) {
                if drip != u16::MAX {
                    drip = u16::MAX;
                    peer.wire.get(id, &format!("/drip?{drip}"))?;
                    id += 2;
                }
                peer.step()?;
                continue;
            }
            if dice.roll(100) == 0 {
                drip = dice.pick(&[0, 1, 1000]);
                peer.wire.get(id, &format!("/drip?{drip}"))?;
                id += 2;
            }
            let at = dice.roll(loads.len());
            let (stream, left) = loads[at];
            if left != 0 && peer.credit(stream) == 0 {
                continue;
            }
            let left = left - peer.send(stream, left)?;
            loads[at].1 = left;
            if left == 0 {
                loads.remove(at);
            }
        }
        peer.wire.get(id, &format!("/drip?{}", u16::MAX))?;
        let mut open: BTreeSet<u32> = (1..=id).step_by(2).collect();
        while !open.is_empty() {
            let frame = peer.hear()?;
            assert!(matches!(frame.kind, 0 | 1), "{seed}: {frame:?}");
            if frame.bits & 1 != 0 {
                open.remove(&frame.id);
            }
        }
    }
    Ok(())
}
