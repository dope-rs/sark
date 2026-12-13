pub mod common;

use common::schedule::{
    Drive as _, Rows, TURN,
    turns::{Blocked, Stage, Writer},
};
use sark_core::manifold::schedule::{Activation, Wake};

#[test]
fn resumes_control() {
    let key = Rows::key(0);
    for (block, wake) in [
        (Blocked::Connection, Wake::Connection),
        (Blocked::Stream, Wake::Stream(key)),
    ] {
        for (stage, wait, turns) in [(Stage::Head, None, 2), (Stage::Trailer, Some(block), 1)] {
            let mut run = Rows::try_runtime::<_, 1>().expect("one row");
            Rows::try_insert(&mut run, key, stage, Activation::control(wait))
                .expect("control insertion");
            let mut writer = Writer {
                block: Some(block),
                remaining: turns,
                ..Writer::default()
            };
            if wait.is_none() {
                writer.drive(&mut run);
                assert!(!run.has_runnable());
            }
            assert_eq!(run.wake(wake), 1);
            let report = writer.drive(&mut run);
            assert_eq!((writer.control, writer.data), (turns, 0));
            if wait.is_some() {
                assert_eq!(report.completed, 1);
            } else {
                assert!(matches!(run.get(key), Some(Stage::Body)));
            }
        }
    }
}

#[test]
fn preserves_egress_order() {
    let keys = [0, 1].map(Rows::key);
    for fused in [false, true] {
        let mut run = Rows::try_runtime::<_, 2>().expect("two rows");
        let (stage, start) = if fused {
            (Stage::Fused, Activation::control(None))
        } else {
            (Stage::Body, Activation::data(None))
        };
        Rows::try_insert(&mut run, keys[0], stage, start).expect("first owner");
        Rows::try_insert(&mut run, keys[1], Stage::Body, Activation::data(None)).expect("peer");
        let mut writer = Writer {
            block: Some(Blocked::Egress),
            remaining: 1,
            ..Writer::default()
        };
        assert!(writer.drive(&mut run) == TURN);
        assert!(!run.has_runnable());
        assert_eq!((writer.control, writer.data), (usize::from(fused), 1));
        run.wake_egress();
        writer.remaining = 1;
        assert!(writer.drive(&mut run) == TURN);
        assert!(matches!(
            run.get(keys[usize::from(fused)]),
            Some(Stage::Trailer)
        ));
        assert!(matches!(
            run.get(keys[usize::from(!fused)]),
            Some(Stage::Body)
        ));
        assert_eq!((writer.control, writer.data), (usize::from(fused), 2));
    }
}
