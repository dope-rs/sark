use crate::head;

#[derive(Clone, Copy)]
pub struct Terms<'a> {
    pub verb: crate::Verb,
    pub lines: head::Lines<'a>,
}
