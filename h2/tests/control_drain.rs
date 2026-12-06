use sark_core::manifold::schedule::Quiescence;
use sark_h2::conn::machine::{Connection, ops::Drain};
use sark_http::field::metadata::block::Plan;

#[test]
fn drains_gracefully() {
    use sark_h2::frame::{layout::Header, numbers::Type};

    let mut conn = Connection::<Plan>::try_new().expect("server carrier");
    conn.transfer().drain(usize::MAX);
    assert!(matches!(
        conn.control().drain(Quiescence::Busy),
        Drain::Pending
    ));
    let out = conn.output().0;
    let header = Header::parse(out).expect("graceful GOAWAY");
    assert!(header.kind == Type::GoAway);
    assert!(conn.status().lifecycle().is_goaway());
    assert!(conn.status().lifecycle().is_draining());
    assert!(matches!(
        conn.control().finish(Quiescence::Busy),
        Drain::Pending
    ));
    assert!(!conn.status().lifecycle().is_closing());
    assert!(matches!(
        conn.control().finish(Quiescence::Quiet),
        Drain::Complete
    ));
    assert!(!conn.status().lifecycle().is_draining());
    assert!(conn.status().lifecycle().is_closing());
    assert!(matches!(
        conn.control().finish(Quiescence::Quiet),
        Drain::Pending
    ));
}

#[test]
fn changes_mode() {
    use sark_h2::frame::numbers::ErrorCode;

    let mut conn = Connection::<Plan>::try_new().expect("server carrier");
    conn.transfer().drain(usize::MAX);
    conn.control().goaway(ErrorCode::NoError);
    let bytes = conn.queued();
    assert!(conn.status().lifecycle().is_closing());
    assert!(matches!(
        conn.control().drain(Quiescence::Busy),
        Drain::Pending
    ));
    assert!(conn.status().lifecycle().is_draining());
    assert!(!conn.status().lifecycle().is_closing());
    assert_eq!(conn.queued(), bytes);
    conn.control().goaway(ErrorCode::InternalError);
    assert!(conn.status().lifecycle().is_closing());
    assert!(!conn.status().lifecycle().is_draining());
    assert_eq!(conn.queued(), bytes);
    assert!(matches!(
        conn.control().finish(Quiescence::Quiet),
        Drain::Pending
    ));
}
