use crate::common::conn::next_event;
use sark_http::field::metadata::block;
pub mod common;

use dope_quic::{errors::Code, wire::stream::Id};
use o3::buffer::storage::Shared;
use o3::depot::{capacity, queue::ring};
use sark_core::manifold::stream::Boundary;
use sark_h3::conn::{Connection, Error, event, io::Receive};

#[test]
fn discards_wrapped_events() {
    use event::{Event, Token};

    let mut events =
        ring::Fifo::<Event<'_>>::try_new(capacity::Count::new(8)).expect("valid event queue");
    let target = Token::new(0).expect("bounded stream");
    let other = Token::new(4).expect("bounded stream");
    for _ in 0..6 {
        events
            .vacant()
            .expect("event capacity")
            .push_back(Event::GoAway { id: 0 });
        events.pop_front().expect("queued event");
    }
    let mut conn = Connection::<_, _, block::Plan>::new().expect("request server");
    let headers: &[u8] = b"\x01\x1b\0\0\xd4\xd7\x50\x0cexample.test\x51\x07/upload";
    Receive::new(&mut conn)
        .append(Id::ZERO, Shared::from(headers), Boundary::More)
        .expect("receive request headers");
    let _ = next_event(&mut conn).expect("poll request event");
    let [(first, bytes), (last, pushed)] = [
        (b"\0\x03abc".as_slice(), Boundary::More),
        (b"\0\x02de".as_slice(), Boundary::End),
    ]
    .map(|(wire, boundary)| {
        Receive::new(&mut conn)
            .append(Id::ZERO, wire, boundary)
            .expect("DATA fixture");
        match next_event(&mut conn).expect("DATA event") {
            Some(Event::Data { message, data }) => (message, data),
            _ => panic!("DATA event"),
        }
    });
    for event in [
        Event::Finished { stream_id: other },
        Event::Data {
            message: first,
            data: bytes,
        },
        Event::GoAway { id: 17 },
        Event::PushData {
            message: last,
            push_id: 2,
            data: pushed,
        },
        Event::Reset {
            stream_id: other,
            error_code: Code::from_u16(23),
            origin: event::Origin::Transport,
            released: 11,
        },
        Event::Reset {
            stream_id: target,
            error_code: Code::from_u16(29),
            origin: event::Origin::Transport,
            released: 7,
        },
        Event::Finished { stream_id: target },
    ] {
        events.vacant().expect("event capacity").push_back(event);
    }
    assert!(matches!(
        Event::try_discard(&mut events, target),
        Ok((5, 7))
    ));
    assert!(matches!(
        Event::try_discard(&mut events, target),
        Ok((0, 0))
    ));
    assert!(
        matches!(events.pop_front(), Some(Event::Finished { stream_id }) if stream_id == other)
    );
    assert!(matches!(events.pop_front(), Some(Event::GoAway { id: 17 })));
    assert!(
        matches!(events.pop_front(), Some(Event::Reset { stream_id, error_code, released: 11, .. }) if stream_id == other && error_code == Code::from_u16(23))
    );
    assert!(events.is_empty());
}

#[test]
fn drains_after_overflow() {
    use event::{Event, Token};

    let mut events = ring::Fifo::<Event<'_>>::try_new(capacity::Count::new(6)).expect("capacity");
    let target = Token::new(0).expect("target stream");
    let other = Token::new(4).expect("other stream");
    for (id, released) in [
        (other, 9),
        (target, usize::MAX),
        (other, 8),
        (target, 1),
        (target, 3),
        (other, 7),
    ] {
        events
            .vacant()
            .expect("event capacity")
            .push_back(Event::Reset {
                stream_id: id,
                released,
                error_code: Code::from_u16(1),
                origin: event::Origin::Transport,
            });
    }
    assert!(matches!(
        Event::try_discard(&mut events, target),
        Err(Error::CreditOverflow {
            accumulated: usize::MAX,
            additional: 1
        })
    ));
    for expected in [9, 8, 7] {
        assert!(
            matches!(events.pop_front(), Some(Event::Reset { stream_id, released, .. }) if stream_id == other && released == expected)
        );
    }
    assert!(events.is_empty());
}
