/// how a text is spelled
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    Line,
    Path,
    Form,
}

impl Code {
    /// the letters that stand for themselves in a path
    pub(in crate::request) const PATH: u128 = !(1 << b'%');
    /// and those in a query or a form
    pub(in crate::request) const FORM: u128 = Self::PATH & !(1 << b'+');
}
