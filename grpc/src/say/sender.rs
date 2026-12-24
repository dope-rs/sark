use sark::{head, request};
use std::marker;

/// the messages of an answer as they go out, one by one; one part of a message writes its answer
///
/// ```compile_fail,E0080
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
/// struct Shop;
///
/// #[sark::routes]
/// impl Shop {
///     #[get("/")]
///     async fn both(one: sark_grpc::Sender<u32>, two: sark_fiber::Stream) {}
/// }
/// ```
pub struct Sender<T> {
    stream: sark_fiber::Stream,
    item: marker::PhantomData<fn(T)>,
}

impl<T> head::Fields<'_> for Sender<T> {
    type Slots = ();
    type Held = head::Own<()>;
}

impl<'a, T> request::Argument<'a> for Sender<T> {
    const FLOWS: bool = true;
    const WRITES: bool = true;

    fn take(request: &request::Request<'a>, (): ()) -> Result<Self, sark::Refusal> {
        Ok(Self {
            stream: sark_fiber::Stream::take(request, ())?,
            item: marker::PhantomData,
        })
    }
}

impl<T: prost::Message> Sender<T> {
    #[dope_fiber::fiber]
    pub async fn send(&mut self, value: T) -> Result<(), crate::Status> {
        use crate::say::message::Message;
        self.stream.send(Message::new(value)?).await?;
        Ok(())
    }
}
