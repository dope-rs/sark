use crate::reply;
use std::borrow;

/// the value of a header; an absent one leaves out its whole line
pub trait Value {
    /// no table of a wire keeps it
    const SECRET: bool = false;

    fn write(&self, out: &mut reply::Sheet<'_>);

    fn is_absent(&self) -> bool {
        false
    }
}

impl Value for [u8] {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run(self);
    }
}

impl Value for str {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run(self);
    }
}

impl Value for String {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        self.as_str().write(out);
    }
}

impl Value for borrow::Cow<'_, str> {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        self.as_ref().write(out);
    }
}

impl<V: Value + ?Sized> Value for &V {
    const SECRET: bool = V::SECRET;

    fn write(&self, out: &mut reply::Sheet<'_>) {
        (**self).write(out);
    }

    fn is_absent(&self) -> bool {
        (**self).is_absent()
    }
}

impl<V: Value> Value for Option<V> {
    const SECRET: bool = V::SECRET;

    fn write(&self, out: &mut reply::Sheet<'_>) {
        if let Some(value) = self {
            value.write(out);
        }
    }

    fn is_absent(&self) -> bool {
        self.is_none()
    }
}

macro_rules! numbers {
    ($($number:ty)*) => {$(
        impl Value for $number {
            #[inline(always)]
            fn write(&self, out: &mut reply::Sheet<'_>) {
                use o3::proof::decimal::Printer;
                out.run(Printer::new(*self));
            }
        }
    )*};
}

numbers!(u8 u16 u32 u64 u128 usize i8 i16 i32 i64 i128 isize);
