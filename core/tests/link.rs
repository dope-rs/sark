fn text(link: &sark::Link) -> Option<Vec<u8>> {
    link.rest().map(|rest| rest.as_ref().to_vec())
}

/// what waits for the wire stands in one text; where that finds no room, what waited before stays
#[test]
fn holds() {
    use dope_test::Turn;
    use sark::Refusal;
    for (turn, room) in [(Turn::new(), Ok(())), (Turn::poor(), Err(Refusal::Busy))] {
        use dope_manifold::io::Seen;
        use dope_test::Clock;
        use sark::{
            Way,
            reply::{Owed, Wire},
        };
        let pass = turn.pass(Clock::tick(0));
        let seen = Seen::from(&pass);
        let link = sark::Link::new(Wire::One, 100);
        assert_eq!(link.way(), Way::Open);
        assert_eq!(link.hold(Owed::from(&b"one"[..]), &seen), Ok(()));
        assert_eq!(link.way(), Way::Busy);
        assert_eq!(link.hold(Owed::from(&b", two"[..]), &seen), room);
        let all: &[u8] = if room.is_ok() { b"one, two" } else { b"one" };
        assert_eq!(text(&link).as_deref(), Some(all));
        assert_eq!(text(&link), None);
        assert_eq!(link.way(), Way::Open);
    }
}
