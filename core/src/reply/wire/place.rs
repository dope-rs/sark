/// where a body goes: nowhere, behind its head on one sheet, out by itself, or in parts as they come
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    None,
    Near,
    Far,
    Open,
}
