/// how the bytes of a request become its message
pub trait Reader<T> {
    fn read(bytes: &[u8]) -> Result<T, prost::DecodeError>;
}

/// by prost
pub enum Any {}

/// what comes in the order of the schema is read straight, prost reads the rest
pub enum Known {}

impl<T: prost::Message + Default> Reader<T> for Any {
    fn read(bytes: &[u8]) -> Result<T, prost::DecodeError> {
        T::decode(bytes)
    }
}

impl<T: crate::Front + prost::Message + Default> Reader<T> for Known {
    #[inline(always)]
    fn read(bytes: &[u8]) -> Result<T, prost::DecodeError> {
        use crate::Fields;
        let mut value = T::default();
        let mut fields = Fields::new(bytes);
        value.front(&mut fields);
        let rest = fields.rest();
        if !rest.is_empty() {
            value.merge(rest)?;
        }
        Ok(value)
    }
}
