use std::num;

pub trait Number {}

impl Number for u8 {}
impl Number for u16 {}
impl Number for u32 {}
impl Number for u64 {}
impl Number for u128 {}
impl Number for usize {}
impl Number for i8 {}
impl Number for i16 {}
impl Number for i32 {}
impl Number for i64 {}
impl Number for i128 {}
impl Number for isize {}

impl Number for num::NonZeroU8 {}
impl Number for num::NonZeroU16 {}
impl Number for num::NonZeroU32 {}
impl Number for num::NonZeroU64 {}
impl Number for num::NonZeroU128 {}
impl Number for num::NonZeroUsize {}
impl Number for num::NonZeroI8 {}
impl Number for num::NonZeroI16 {}
impl Number for num::NonZeroI32 {}
impl Number for num::NonZeroI64 {}
impl Number for num::NonZeroI128 {}
impl Number for num::NonZeroIsize {}

impl<T: Number> Number for Option<T> {}
