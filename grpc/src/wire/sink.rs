/// takes a message as its fields
pub trait Sink: Sized {
    type Sent;

    /// gives itself back if prost shall write the message
    fn take<const N: usize>(self, fields: [crate::Field<'_>; N]) -> Result<Self::Sent, Self>;
}
