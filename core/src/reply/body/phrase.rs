use crate::reply;
use o3::{data::bytes::write, proof::decimal};

/// a value as plain text; a tuple of them is one text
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

macro_rules! numbers {
    ($($number:ty)*) => {$(
        impl Phrase for $number {
            const MOST: usize = decimal::Printer::<Self>::LIMIT;

            #[inline(always)]
            fn text(&self) -> impl write::Phrase {
                decimal::Printer::new(*self)
            }

            #[inline(always)]
            fn size(&self) -> usize {
                match usize::try_from(*self) {
                    Ok(number) => reply::Places::of(number).count(),
                    Err(_) => decimal::Printer::new(*self).width().get(),
                }
            }
        }
    )*};
}

numbers!(u8 u16 u32 u64 u128 usize i8 i16 i32 i64 i128 isize);

macro_rules! tuples {
    ($first:ident $($name:ident)*) => {
        impl<$first: Phrase, $($name: Phrase),*> Phrase for ($first, $($name,)*) {
            const MOST: usize = $first::MOST$(.saturating_add($name::MOST))*;

            #[inline(always)]
            fn text(&self) -> impl write::Phrase {
                #[expect(non_snake_case, reason = "one name for a type and its value")]
                let ($first, $($name,)*) = self;
                let text = $first.text();
                $(let text = (text, $name.text());)*
                text
            }

            #[inline(always)]
            fn size(&self) -> usize {
                #[expect(non_snake_case, reason = "one name for a type and its value")]
                let ($first, $($name,)*) = self;
                $first.size()$( + $name.size())*
            }
        }
    };
}

tuples!(A);
tuples!(A B);
tuples!(A B C);
tuples!(A B C D);
tuples!(A B C D E);
tuples!(A B C D E F);
tuples!(A B C D E F G);
tuples!(A B C D E F G H);
