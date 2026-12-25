use sark::reply;

/// what a call answers, its message written by `W`
pub trait Reply<M, W> {
    type Message;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent;
}

impl<W: crate::Writer<T>, T: prost::Message> Reply<(), W> for T {
    type Message = T;

    #[inline(always)]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        W::send(self, out)
    }
}

impl<W: crate::Writer<T>, N: reply::Headers, T: prost::Message> Reply<(N,), W> for (N, T) {
    type Message = T;

    #[inline(always)]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        W::send(self.1, out.with(self.0))
    }
}

impl<W, R: Reply<M, W>, E: Into<crate::Status>, M> Reply<[M; 1], W> for Result<R, E> {
    type Message = R::Message;

    #[inline(always)]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        match self {
            Ok(reply) => reply.send(out),
            Err(error) => sark::Response::send(error.into(), out),
        }
    }
}

/// `None`: NOT_FOUND
impl<W, R: Reply<M, W>, M> Reply<(Option<M>,), W> for Option<R> {
    type Message = R::Message;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        match self {
            Some(reply) => reply.send(out),
            None => {
                use sark::{Refusal, Response as _};
                crate::Status::from(Refusal::Missing).send(out)
            }
        }
    }
}
