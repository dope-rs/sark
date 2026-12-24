use crate::ask;
use o3::data::bytes::write;
use sark::{head, reply};

/// a field that is known when the program is compiled
///
/// ```compile_fail,E0080
/// use sark_h1::ask::Field;
///
/// const HOST: Field = Field::new("host", "elsewhere");
/// ```
#[derive(Debug)]
pub struct Field(pub(super) write::Fixed<128>);

impl Field {
    pub const fn new(name: &'static str, value: &str) -> Self {
        use sark::reply::Wire;
        assert!(
            !is_ours(name.as_bytes()),
            "a field that belongs to the connection"
        );
        let name = head::Name::new(name).as_str();
        Self(Wire::One.line(name, value.as_bytes()))
    }
}

pub(super) const fn is_ours(name: &[u8]) -> bool {
    use sark::head::Known;
    if let Some(start) = name.first_chunk::<14>()
        && start.eq_ignore_ascii_case(b"sec-websocket-")
    {
        return true;
    }
    const OURS: u32 = Known::LINK | Known::Host.bit() | Known::Length.bit() | Known::Te.bit();
    matches!(Known::find(name), Some(known) if known.is_in(OURS))
}

pub(super) fn line(
    sheet: &mut reply::Sheet<'_>,
    name: &str,
    value: impl reply::Value,
) -> Result<(), ask::Wrong> {
    use o3::data::bytes::scan::Class;
    if value.is_absent() {
        return Ok(());
    }
    let name = name.as_bytes();
    if name.is_empty()
        || !Class::<{ head::Name::TOKEN }, true>::cut(name).1.is_empty()
        || is_ours(name)
    {
        return Err(ask::Wrong::Field);
    }
    sheet.run((name, ": "));
    sheet.value(&value);
    sheet.run("\r\n");
    Ok(())
}
