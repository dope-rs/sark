mod first;
mod front;
mod names;
mod reader;
pub(crate) mod said;
mod short;

pub(crate) use front::Front;
pub(crate) use names::Names;
pub(crate) use reader::{Fault, Reader};
pub(crate) use short::Short;

use sark::head;

/// the head of a request, what its answer will owe, and what stands behind it
#[derive(Debug)]
pub struct Head<'a> {
    pub head: head::Head<'a>,
    pub after: crate::After,
    pub rest: &'a [u8],
}

impl<'a> Head<'a> {
    pub fn read(window: &'a [u8]) -> Result<Option<Self>, sark::Refusal> {
        match Self::whole(window) {
            Ok(head) => Ok(Some(head)),
            Err(Short::More) => Ok(None),
            Err(Short::Refused(refusal)) => Err(refusal),
        }
    }

    fn whole(window: &'a [u8]) -> Result<Self, Short> {
        let mut front = match Front::usual(window) {
            Some(front) => front,
            None => Front::other(Front::begin(window))?,
        };
        let (after, rest) = front.fill::<()>(Names::ALL, &mut ())?;
        Ok(Self {
            head: front.head,
            after,
            rest,
        })
    }
}
