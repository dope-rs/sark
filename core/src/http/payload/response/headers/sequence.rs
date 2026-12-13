use crate::http::{
    field::Sink,
    payload::response::headers::{Application, Fields, Group, Line},
};

pub trait Sequence<D: Fields> {
    const RANGE: Option<(usize, usize)>;
    const GROUP: Group<'static> = crate::literal!(match Self::RANGE {
        Some((0, len)) if len == D::FIELDS.entries().len() => Ok(D::FIELDS),
        _ => Err(()),
    });

    fn emit<'field, S: Sink<'field, Application>>(out: S) -> Result<S, S::Error>;
}

impl<D: Fields> Sequence<D> for () {
    const RANGE: Option<(usize, usize)> = Some((0, 0));

    fn emit<'field, S: Sink<'field, Application>>(out: S) -> Result<S, S::Error> {
        Ok(out)
    }
}

impl<D: Fields, const I: usize, L: Sequence<D>, R: Sequence<D>> Sequence<D> for Line<D, I, L, R> {
    const RANGE: Option<(usize, usize)> = match (L::RANGE, I.checked_add(1), R::RANGE) {
        (Some((first, before)), Some(next), Some((after, last)))
            if (before == 0 || before == I) && (last == 0 || after == next) =>
        {
            Some((
                if before == 0 { I } else { first },
                if last == 0 { next } else { last },
            ))
        }
        _ => None,
    };

    fn emit<'field, S: Sink<'field, Application>>(out: S) -> Result<S, S::Error> {
        R::emit(L::emit(out)?.constant::<Self>()?)
    }
}
