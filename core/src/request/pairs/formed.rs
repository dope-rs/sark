use crate::request;

pub trait Formed<'a, M>: Sized {
    fn read(text: &'a [u8], name: &'static str) -> Result<Self, request::Wrong>;
}

impl<'a, M, T: request::Param<'a, M>> Formed<'a, (M,)> for T {
    #[inline(always)]
    fn read(text: &'a [u8], name: &'static str) -> Result<Self, request::Wrong> {
        let value = 'find: {
            use crate::request::Entries;
            for (key, value) in Entries::new(text) {
                if key.is_named(name) {
                    break 'find value.parse();
                }
            }
            T::missing()
        };
        match value {
            Ok(value) => Ok(value),
            Err(cause) => Err(request::Wrong { name, cause }),
        }
    }
}
