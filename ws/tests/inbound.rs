pub mod common;

use common::protocol::{Payload as _, SPLIT_TEXT, TEXT_PREFIX, TEXT_SUFFIX};
use dope_test::alloc::Tracker;
use o3::alloc;
use sark_ws::{
    fragment::{Message, Utf8},
    inbound::{ClientPeer, Decode, Event, Fault, Inbound, Peer, Prepared, ServerPeer},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn pending_size() {
    assert_eq!(size_of::<Inbound<ClientPeer>>(), size_of::<[usize; 6]>());
}

#[test]
fn oversized_control() {
    control::<ClientPeer>(&[0x89, 0xfe, 0, 126, 1, 2, 3, 4]);
    control::<ServerPeer>(&[0x89, 0x7e, 0, 126]);
}

fn control<P: Peer>(head: &[u8]) {
    let mut input = Inbound::<P>::new(usize::MAX);
    assert_eq!(
        input.decode(head, usize::MAX).err(),
        Some(Fault::Control {
            fin: true,
            length: 126
        })
    );
}

#[test]
fn pending_work() {
    let mut input = Inbound::<ClientPeer>::new(usize::MAX);
    let head = [0x82, 0xfe, 0x01, 0x00, 1, 2, 3, 4];
    Tracker::no_alloc(|| {
        assert!(matches!(
            input.decode(&head, usize::MAX),
            Ok(Decode::NeedMore)
        ));
    });
    assert!(matches!(
        input.decode(&[0xff, 0xff], usize::MAX),
        Ok(Decode::NeedMore)
    ));
}

#[test]
fn direct_borrow() {
    let mut input = Inbound::<ServerPeer>::new(usize::MAX);
    let wire = b"\x81\x02ok";
    let Some(Prepared::Message(ready)) = wire.try_prepare(&mut input).expect("frame") else {
        panic!("message");
    };
    assert!(matches!(
        ready.commit(),
        Message::WholeText(data) if data.as_ptr() == wire[2..].as_ptr()
    ));
}

#[test]
fn reply_retry() {
    for wire in [b"\x89\x02ok".as_slice(), b"\x88\x05\x03\xe8bye"] {
        let mut input = Inbound::<ServerPeer>::new(usize::MAX);
        assert!(matches!(
            wire.try_prepare(&mut input),
            Ok(Some(Prepared::Required(_)))
        ));
        assert_eq!(input.required(), Some(wire.len()));
        let Some(Prepared::Required(reply)) = wire.try_prepare(&mut input).expect("retry") else {
            panic!("reply");
        };
        match (wire[0], reply.commit()) {
            (0x89, Event::Ping(b"ok")) => {}
            (0x88, Event::Close(close)) => {
                assert_eq!((close.code(), close.reason()), (Some(1000), "bye"));
            }
            _ => panic!("event"),
        }
        assert_eq!(input.required(), None);
    }
}

#[test]
fn split_text() {
    for (first, last, expected) in SPLIT_TEXT {
        let mut input = Inbound::<ServerPeer>::new(usize::MAX);
        let Some(Prepared::Fragment(part)) = first.try_prepare(&mut input).expect("start") else {
            panic!("fragment");
        };
        part.commit();
        let expected = match expected {
            Ok(text) => text,
            Err(error) => {
                assert_eq!(last.try_prepare(&mut input).err(), Some(Fault::Text(error)));
                continue;
            }
        };
        assert!(matches!(
            last.try_prepare(&mut input),
            Ok(Some(Prepared::Message(_)))
        ));
        let Some(Prepared::Message(done)) = last.try_prepare(&mut input).expect("retry") else {
            panic!("message");
        };
        assert!(matches!(done.commit(), Message::JoinedText(text) if text == expected));
    }
}

#[test]
fn invalid_split_tail() {
    for (head, tail, valid, attempts) in [(b'a', 0xff, 1, 2), (0xe2, b'A', 0, 1)] {
        let mut input = Inbound::<ServerPeer>::new(usize::MAX);
        let first = [0x01, 1, head];
        let Some(Prepared::Fragment(part)) = first.try_prepare(&mut input).expect("start") else {
            panic!("fragment");
        };
        part.commit();
        let wire = [0x80, 1, tail];
        let error = Fault::Text(Utf8 {
            valid,
            error: Some(1),
        });
        for _ in 0..attempts {
            let Decode::Ready(frame) = input.decode(&wire, usize::MAX).expect("decode") else {
                panic!("frame");
            };
            let range = frame.range();
            assert_eq!(frame.prepare(&wire[range]).err(), Some(error));
        }
    }
}

#[test]
fn fragment_retry() {
    let mut input = Inbound::<ServerPeer>::new(usize::MAX);
    let error = Fault::Allocation(alloc::Error::Exhausted);
    assert_eq!(error.close_code(), 1011);
    for (finale, wire) in [(false, TEXT_PREFIX), (true, TEXT_SUFFIX)] {
        assert_eq!(
            Tracker::fail_after(0, || wire.try_prepare(&mut input)).err(),
            Some(error)
        );
        if finale {
            assert!(matches!(
                wire.try_prepare(&mut input),
                Ok(Some(Prepared::Message(_)))
            ));
        }
        let ready = wire.try_prepare(&mut input).expect("retry");
        match (finale, ready) {
            (false, Some(Prepared::Fragment(first))) => {
                Tracker::no_alloc(|| first.commit());
            }
            (true, Some(Prepared::Message(last))) => {
                let event = Tracker::no_alloc(|| last.commit());
                assert!(matches!(event, Message::JoinedText(text) if text == "€abcdefghijklmnop"));
            }
            _ => panic!("fragment"),
        }
    }
}
