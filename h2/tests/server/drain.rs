use sark_core::http::field::metadata::block::Plan;
use sark_core::manifold::schedule::Quiescence;
use sark_h2::conn::machine::{Connection, ops::Drain};

#[test]
fn drains_gracefully() {
    use sark_h2::frame::{layout::Header, numbers::Type};

    let mut conn = Connection::<Plan>::try_new().expect("server carrier");
    conn.consume(usize::MAX);
    assert!(matches!(
        Drain::begin(conn.egress(), Quiescence::Busy),
        Drain::Pending
    ));
    let out = conn.protocol().output().0;
    let header = Header::parse(out).expect("graceful GOAWAY");
    assert!(header.kind == Type::GoAway);
    assert!(conn.state().lifecycle().is_goaway());
    assert!(conn.state().lifecycle().is_draining());
    assert!(matches!(
        Drain::finish(conn.egress(), Quiescence::Busy),
        Drain::Pending
    ));
    assert!(!conn.state().lifecycle().is_closing());
    assert!(matches!(
        Drain::finish(conn.egress(), Quiescence::Quiet),
        Drain::Complete
    ));
    assert!(!conn.state().lifecycle().is_draining());
    assert!(conn.state().lifecycle().is_closing());
    assert!(matches!(
        Drain::finish(conn.egress(), Quiescence::Quiet),
        Drain::Pending
    ));
}

#[test]
fn changes_mode() {
    use sark_h2::frame::numbers::ErrorCode;

    let mut conn = Connection::<Plan>::try_new().expect("server carrier");
    conn.consume(usize::MAX);
    conn.goaway(ErrorCode::NoError);
    let bytes = conn.protocol().queued();
    assert!(conn.state().lifecycle().is_closing());
    assert!(matches!(
        Drain::begin(conn.egress(), Quiescence::Busy),
        Drain::Pending
    ));
    assert!(conn.state().lifecycle().is_draining());
    assert!(!conn.state().lifecycle().is_closing());
    assert_eq!(conn.protocol().queued(), bytes);
    conn.goaway(ErrorCode::InternalError);
    assert!(conn.state().lifecycle().is_closing());
    assert!(!conn.state().lifecycle().is_draining());
    assert_eq!(conn.protocol().queued(), bytes);
    assert!(matches!(
        Drain::finish(conn.egress(), Quiescence::Quiet),
        Drain::Pending
    ));
}
