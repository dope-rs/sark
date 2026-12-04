pub mod common;

use common::conn::bridge::{Pair, Releases};
use sark_core::{
    life::{Event, mode::Observed},
    manifold::stream::Boundary,
};
use sark_h3::{
    link::Flush,
    manifold::{Session, owners::Projection},
};
use sark_http::field::metadata::block;
use sark_http::owner::{Change, cause};

#[test]
fn closes_remaining_output() {
    let Pair {
        client: mut quic, ..
    } = Pair::try_new().expect("QUIC pair");
    let mut session = Session::<_, block::Response>::new().expect("session");
    let first = quic
        .access(|mut scope| session.egress().open_scope(&mut scope))
        .expect("first stream");
    session
        .send()
        .bind(first)
        .expect("first owner")
        .owned(vec![1; 64], Boundary::End)
        .expect("first output");
    assert!(matches!(
        quic.access(|mut scope| session.egress().flush_scope(&mut scope))
            .expect("transport output"),
        Flush::Drained
    ));
    let ids = [(2, 128), (3, 256)].map(|(byte, len)| {
        let target = quic
            .access(|mut scope| session.egress().open_scope(&mut scope))
            .expect("staged stream");
        session
            .send()
            .bind(target)
            .expect("staged owner")
            .owned(vec![byte; len], Boundary::End)
            .expect("staged output");
        target.stream_id()
    });
    let charges = ids.map(|id| session.h3().retained(id).expect("staged charge"));
    let origin = quic.access(|scope| scope.registry().origin());
    let mut observer = Observed::new(Releases::default());
    let _closed = Projection::new(&mut observer, origin).close(session);
    let released = observer.into_inner().0;
    assert_eq!(released.len(), 2);
    for ((id, charge), event) in ids.into_iter().zip(charges).zip(released) {
        assert!(matches!(
            event,
            Some(Event::ResponseOwnership(effect))
                if effect.key().connection() == origin
                    && effect.key().stream() == id
                    && effect.charge() == charge
                    && matches!(effect.change(), Change::StagingReleased(cause::Staging::Closed))
        ));
    }
}
