use sark::reply;

/// how a message becomes the bytes of an answer
pub trait Writer<T> {
    fn send<C, H>(value: T, out: reply::Out<'_, C, H>) -> reply::Sent
    where
        C: reply::Carrier,
        H: reply::Headers;
}

impl<T: prost::Message> Writer<T> for crate::Any {
    fn send<C, H>(value: T, out: reply::Out<'_, C, H>) -> reply::Sent
    where
        C: reply::Carrier,
        H: reply::Headers,
    {
        use crate::say::{done::Done, message::Message};
        use sark::Response as _;
        match Message::new(value) {
            Ok(message) => message.lay(out, Done),
            Err(error) => error.send(out),
        }
    }
}

impl<T: crate::Front + prost::Message> Writer<T> for crate::Known {
    #[inline(always)]
    fn send<C, H>(value: T, out: reply::Out<'_, C, H>) -> reply::Sent
    where
        C: reply::Carrier,
        H: reply::Headers,
    {
        use crate::wire::lay::Lay;
        match value.fields(Lay(out)) {
            Ok(sent) => sent,
            Err(Lay(out)) => <crate::Any as Writer<T>>::send(value, out),
        }
    }
}
