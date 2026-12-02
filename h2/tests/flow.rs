use sark_h2::{
    flow,
    flow::{Pair, Window},
    frame::numbers::Increment,
};

#[test]
fn initial_and_stalled() {
    assert_eq!(Window::INITIAL, 65_535);
    assert_eq!(Window::MAX, 0x7fff_ffff);
    assert!(Window::default() == Window::new());
    assert_eq!(Window::new().value(), 65_535);
    for (value, available, stalled) in [(65_535, 65_535, false), (0, 0, true), (-5, 0, true)] {
        let window = Window::with(value);
        assert_eq!(
            (window.available(), window.is_stalled()),
            (available, stalled)
        );
    }
}

#[test]
fn increase_credit() {
    for (value, increment, expected) in [
        (65_535, 1000, 66_535),
        (0, Window::MAX as u32, Window::MAX),
        (-50_000, 60_000, 10_000),
    ] {
        let mut window = Window::with(value);
        window
            .increase(Increment::new(increment).expect("increment"))
            .expect("credit");
        assert_eq!(window.value(), expected);
        assert!(!window.is_stalled());
    }
    let mut window = Window::with(1);
    let inc = Increment::new(Window::MAX as u32).expect("maximum increment");
    assert_eq!(
        window.increase(inc),
        Err(flow::Increase {
            value: 1,
            committed: 1,
            inc,
        })
    );
}

#[test]
fn adjust_credit() {
    for (delta, value, available, stalled) in [
        (10_000, 75_535, 75_535, false),
        (-100_000, -34_465, 0, true),
    ] {
        let mut window = Window::new();
        window.adjust(delta).expect("credit");
        assert_eq!(
            (window.value(), window.available(), window.is_stalled()),
            (value, available, stalled)
        );
    }
    for (value, delta) in [(Window::MAX, 1), (i32::MIN + 1, -2)] {
        let mut window = Window::with(value);
        assert_eq!(
            window.adjust(delta),
            Err(flow::Adjust {
                value,
                committed: value,
                delta,
            })
        );
        assert_eq!(window.value(), value);
    }
}

#[test]
fn adjust_then_recovers() {
    let mut w = Window::new();
    w.adjust(-200_000)
        .expect("the adjusted window remains in the i32 range");
    assert!(w.is_stalled());
    (w.increase(Increment::new(50_000).expect("positive increment")))
        .as_ref()
        .expect("the first update remains below the window maximum");
    assert_eq!(w.value(), 65_535 - 200_000 + 50_000);
    assert!(w.is_stalled());
    (w.increase(Increment::new(200_000).expect("positive increment")))
        .as_ref()
        .expect("the second update remains below the window maximum");
    assert!(!w.is_stalled());
}

#[test]
fn pair_uses_available_minimum() {
    for (conn, stream, expected) in [(100, 200, 100), (0, 100, 0), (100, -50, 0)] {
        let mut conn = Window::with(conn);
        let mut stream = Window::with(stream);
        let pair = Pair {
            conn: &mut conn,
            stream: &mut stream,
        };
        assert_eq!(pair.available(), expected);
    }
}
