use crate::reply;
use std::borrow;

/// what a handler may give back
pub trait Response<M = ()>: Sized {
    /// no body of this kind is longer
    const MOST: usize = usize::MAX;
    /// whether it asks for the conditions of a file
    const ASKS: bool = false;
    /// whether it can be the body that has come
    const ECHOES: bool = false;
    /// whether it says its status itself, so that no route can
    const SAYS: bool = false;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent;
}

#[diagnostic::do_not_recommend]
impl<T: reply::Plain> Response for T {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.json(&self)
    }
}

/// 204, if no other status was said
impl Response for () {
    const MOST: usize = 0;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        let mut page = out.page();
        if page.status == crate::Status::OK {
            page.status = crate::Status::NO_CONTENT;
        }
        page.blank()
    }
}

impl Response for &str {
    #[inline(always)]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.write(self)
    }
}

impl Response for String {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        use crate::reply::PLAIN;
        out.load(&PLAIN, self.into_bytes().into())
    }
}

impl Response for borrow::Cow<'_, str> {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        match self {
            borrow::Cow::Borrowed(text) => text.send(out),
            borrow::Cow::Owned(text) => text.send(out),
        }
    }
}

impl<T: crate::Encode> Response for Vec<T> {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        match T::own(self) {
            Ok(bytes) => out.load(T::LIST, bytes.into()),
            Err(list) => out.json(&list),
        }
    }
}

impl<T: crate::Encode> Response for &[T] {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        match T::bytes(self) {
            Some(bytes) => out.write(bytes),
            None => out.json(self),
        }
    }
}

impl<T: crate::Encode, const N: usize> Response for [T; N] {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        self.as_slice().send(out)
    }
}

/// `None`: 404
impl<M, T: Response<M>> Response<Option<M>> for Option<T> {
    const MOST: usize = T::MOST;
    const ASKS: bool = T::ASKS;
    const ECHOES: bool = T::ECHOES;
    const SAYS: bool = T::SAYS;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        match self {
            Some(value) => value.send(out),
            None => {
                use crate::Refusal;
                Refusal::Missing.send(out)
            }
        }
    }
}

impl<M, T: Response<M>, E: Into<crate::Error>> Response<Result<M, ()>> for Result<T, E> {
    const MOST: usize = T::MOST;
    const ASKS: bool = T::ASKS;
    const ECHOES: bool = T::ECHOES;
    const SAYS: bool = T::SAYS;

    #[inline(always)]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        match self {
            Ok(value) => value.send(out),
            Err(error) => refuse(
                error.into(),
                out.status(crate::Status::INTERNAL_SERVER_ERROR),
            ),
        }
    }
}

#[cold]
#[inline(never)]
fn refuse<C: reply::Carrier, H: reply::Headers>(
    error: crate::Error,
    out: reply::Out<'_, C, H>,
) -> reply::Sent {
    error.send(out)
}

impl<M, T: Response<M>> Response<(crate::Status, M)> for (crate::Status, T) {
    const MOST: usize = T::MOST;
    const ASKS: bool = T::ASKS;
    const ECHOES: bool = T::ECHOES;
    const SAYS: bool = true;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        self.1.send(out.status(self.0))
    }
}

impl<M, N: reply::Headers, T: Response<M>> Response<(N, M)> for (N, T) {
    const MOST: usize = T::MOST;
    const ASKS: bool = T::ASKS;
    const ECHOES: bool = T::ECHOES;
    const SAYS: bool = T::SAYS;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        self.1.send(out.with(self.0))
    }
}

impl<M, N: reply::Headers, T: Response<M>> Response<(crate::Status, N, M)>
    for (crate::Status, N, T)
{
    const MOST: usize = T::MOST;
    const ASKS: bool = T::ASKS;
    const ECHOES: bool = T::ECHOES;
    const SAYS: bool = true;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        self.2.send(out.status(self.0).with(self.1))
    }
}
