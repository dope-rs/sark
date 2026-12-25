use crate::reply;
use o3::{
    data::bytes::write,
    proof::{decimal, width},
};

/// a value as plain text; a tuple of them is one text
#[diagnostic::on_unimplemented(
    message = "`{Self}` has no plain text",
    label = "a text has one, a whole number, and a tuple of up to eight such values"
)]
pub trait Phrase {
    const MOST: usize = usize::MAX;

    fn text(&self) -> impl write::Phrase;

    /// how long that text is
    #[inline(always)]
    fn size(&self) -> usize {
        write::Phrase::size(&self.text())
    }
}

impl Phrase for str {
    #[inline(always)]
    fn text(&self) -> impl write::Phrase {
        self
    }
}

impl Phrase for String {
    #[inline(always)]
    fn text(&self) -> impl write::Phrase {
        self.as_str()
    }
}

impl<T: Phrase + ?Sized> Phrase for &T {
    const MOST: usize = T::MOST;

    #[inline(always)]
    fn text(&self) -> impl write::Phrase {
        T::text(self)
    }
}

#[diagnostic::do_not_recommend]
impl<T: width::Bitwidth> Phrase for T
where
    [T]: reply::Numbers,
{
    const MOST: usize = decimal::Printer::<Self>::LIMIT;

    #[inline(always)]
    fn text(&self) -> impl write::Phrase {
        decimal::Printer::new(*self)
    }

    #[inline(always)]
    fn size(&self) -> usize {
        use crate::reply::Places;
        Places::letters(*self)
    }
}
