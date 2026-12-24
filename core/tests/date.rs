fn text(date: &sark::Date) -> Vec<u8> {
    use sark::reply::{Sheet, Value};
    let mut out = Sheet::default();
    date.write(&mut out);
    out.text().to_vec()
}

#[test]
fn days() {
    for (second, expected) in [
        (0, "Thu, 01 Jan 1970 00:00:00 GMT"),
        (951782400, "Tue, 29 Feb 2000 00:00:00 GMT"),
        (1797897600, "Tue, 22 Dec 2026 00:00:00 GMT"),
        (253402300799, "Fri, 31 Dec 9999 23:59:59 GMT"),
    ] {
        assert_eq!(text(&sark::Date::new(second)), expected.as_bytes());
        assert_eq!(sark::Date::parse(expected.as_bytes(), 0), Some(second));
    }
}

#[test]
fn forms() {
    let now = 1797897600;
    for value in [
        "Sun, 06 Nov 1994 08:49:37 GMT",
        "Sunday, 06-Nov-94 08:49:37 GMT",
        "Sun Nov  6 08:49:37 1994",
        "Sun Nov 06 08:49:37 1994",
    ] {
        assert_eq!(sark::Date::parse(value.as_bytes(), now), Some(784111777));
    }
    for bad in [
        "Mon, 06 Nov 1994 08:49:37 GMT",
        "Sun, 06 Nov 1994 08:49:37 GMT ",
        "Sun, 06 nov 1994 08:49:37 GMT",
        "Sun, 06 Nov 1994 24:00:00 GMT",
        "Sun, 06 Nov 1994 00:60:00 GMT",
        "Sun, 06 Nov 1994 00:00:61 GMT",
        "Mon, 29 Feb 2100 00:00:00 GMT",
        "Sun Nov 6 08:49:37 1994",
        "Sunday, 06-Nov-94 08:49:37 EST",
        "",
    ] {
        assert_eq!(sark::Date::parse(bad.as_bytes(), now), None, "{bad}");
    }
    assert_eq!(
        sark::Date::parse(b"Saturday, 01-Jan-77 00:00:00 GMT", now),
        Some(220924800)
    );
    assert_eq!(
        sark::Date::parse(b"Wednesday, 01-Jan-76 00:00:00 GMT", now),
        Some(3345062400)
    );
    assert_eq!(
        sark::Date::parse(b"Sat, 31 Dec 2016 23:59:60 GMT", now),
        Some(1483228800)
    );
}

fn day() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let day = SystemTime::now().duration_since(UNIX_EPOCH);
    day.expect("day").as_secs()
}

/// the steady clock says when a second is over, the time of day which one it is
#[test]
fn minute() {
    let start = dope_test::Clock::tick(0);
    let before = day();
    let mut clock = sark::Clock::new(start);
    for later in [0, 1_000, 60_000, 100 * 365 * 86_400_000] {
        let second = clock.stamp(dope_test::Clock::tick(later));
        assert!((before..=day()).contains(&second), "{later}: {second}");
        let said = text(clock.date());
        assert_eq!(sark::Date::parse(&said, second), Some(second));
    }
}
