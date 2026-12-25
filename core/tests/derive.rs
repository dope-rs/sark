#[test]
fn macros() {
    use sark::{
        Error, Status, header,
        reply::{Body, Sheet},
    };
    #[derive(Error)]
    enum Problem {
        Code(#[from] u16),
        Text {
            #[from]
            text: String,
        },
    }
    assert!(matches!(Problem::from(2u16), Problem::Code(2)));
    assert!(matches!(Problem::from(String::new()), Problem::Text { text } if text.is_empty()));
    const GONE: Error = sark::error!(410);
    const MISS: Error = sark::error!(404, "user not found\n");
    assert_eq!(GONE.parts(), (Status::GONE, None));
    assert_eq!(MISS.parts(), (Status::NOT_FOUND, Some("user not found\n")));
    assert_eq!(header!("X-Key").as_str(), "x-key");
    let mut out = Sheet::default();
    let who = "user";
    let lost = sark::error!(404, "no {who} {}", 7,);
    assert_eq!(lost.parts(), (Status::NOT_FOUND, Some("no user 7")));
    sark::text!("{who} visits: {}\n", 1 + 2)
        .write(&mut out, "")
        .expect("text");
    assert_eq!(out.text(), b"user visits: 3\n");
}
