use crate::pack::rows;

/// what a worker reads its heads on
#[derive(Debug, Default)]
pub struct Slate {
    pub rows: rows::Rows,
    /// the letters of a head whose connection keeps no table
    pub text: rows::Pad,
    /// the letters of a query for the page that wants them
    pub query: rows::Pad,
}
