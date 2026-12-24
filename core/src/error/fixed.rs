/// an answer that an error always gives, spelled when the program is compiled
#[derive(Debug)]
pub struct Fixed {
    pub(super) status: crate::Status,
    pub(super) text: Option<&'static str>,
}

impl Fixed {
    pub const fn new(status: crate::Status, text: Option<&'static str>) -> Self {
        Self { status, text }
    }
}
