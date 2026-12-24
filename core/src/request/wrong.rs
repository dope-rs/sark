use crate::request;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wrong {
    pub name: &'static str,
    pub cause: request::Invalid,
}
