/// a message that knows its schema; `sark-grpc-build` derives it for every one that it writes
pub trait Front {
    /// takes its single fields one after the other, in the order in which they are written
    fn front(&mut self, fields: &mut crate::Fields<'_>);

    /// all of its fields as they are written; `to` comes back if prost has to write one of them
    fn fields<S: crate::Sink>(&self, to: S) -> Result<S::Sent, S>;
}
