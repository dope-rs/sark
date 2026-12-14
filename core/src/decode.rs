//! Request decoding plans and response encoding contracts.
use crate::{
    body::{self, admit, credit, flow},
    route,
};
use crate::{
    http::{
        field::{
            metadata::section::{rules, state::decode::Head, storage::Fault},
            text,
        },
        method,
        payload::response::status::Code,
    },
    request::{Id, Tag, span},
};
use core::convert::Infallible;
use o3::{
    buffer::resident::bound,
    mem::slot::{self, Product},
};

#[derive(Debug)]
pub enum FieldError<E> {
    BadRequest,
    Storage(Fault),
    Slot(Tag),
    Span(span::Error),
    Schema(E),
}

impl<E> FieldError<E> {
    pub fn into_schema<C>(self) -> Result<E, HeadError<C>> {
        Err(match self {
            Self::BadRequest => HeadError::BadRequest,
            Self::Storage(error) => HeadError::Storage(error),
            Self::Slot(error) => HeadError::Slot(error),
            Self::Span(error) => HeadError::Span(error),
            Self::Schema(error) => return Ok(error),
        })
    }
}

/// Terminal semantic failure while preparing a request head.
#[derive(PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum HeadError<C = Infallible> {
    BadRequest,
    ContentLength(text::IntError),
    Method(method::Error),
    Bind(crate::request::BindError),
    Storage(Fault),
    Slot(Tag),
    Span(span::Error),
    NotFound,
    Schema(C),
}

impl<C> HeadError<C> {
    pub const fn status(&self) -> Code {
        match self {
            Self::BadRequest
            | Self::ContentLength(_)
            | Self::Method(method::Error::Syntax(_))
            | Self::Bind(_)
            | Self::Storage(_)
            | Self::Slot(_)
            | Self::Span(_)
            | Self::Schema(_) => Code::BAD_REQUEST,
            Self::NotFound => Code::NOT_FOUND,
            Self::Method(method::Error::Allocation(_)) => Code::INTERNAL_SERVER_ERROR,
        }
    }
}

pub trait Decode<'d> {
    type Head;
    type Plan: rules::Policy;
    type Cause;

    /// Response backing bound; executable adapters require it to outlive their driver.
    type Egress: bound::Bound;

    fn try_head(&self, head: Head<Self::Plan>) -> Result<Self::Head, HeadError<Self::Cause>>;
}

/// Routes a native raw head while preserving its compile-time storage prefix.
pub trait Full<'d>: Decode<'d> {
    fn try_prefixed<const PREFIX: usize>(
        &self,
        head: Head<rules::RetainRaw<PREFIX>>,
    ) -> Result<Self::Head, HeadError<Self::Cause>>;
}

pub enum State {}

type Credit<'d, C> = <<C as flow::Codec<'d>>::Buffer as flow::Buffer<'d>>::Credit;
type Finished<'d, H, C, I, R, A = Credit<'d, C>> =
    Product<(), Id<'d>, H, flow::Receiver<'d, C, I, R, admit::Finished, A>>;
type Ready<'a, 'd, H, C, I, R, A, G = ()> = slot::Occupied<'a, Finished<'d, H, C, I, R, A>, G>;

impl State {
    pub fn try_buffered<'a, 'd, H, C: flow::Codec<'d>, I: Copy, R: Copy, A, G>(
        output: slot::Vacant<'a, Finished<'d, H, C, I, R, A>, G>,
        head: H,
        prefix: Id<'d>,
        body: flow::Receiver<'d, C::Buffer, I, R, admit::Buffered, A>,
    ) -> Result<Ready<'a, 'd, H, C, I, R, A, G>, route::Reject> {
        let body = match C::try_load(prefix, body) {
            Ok(body) => body,
            Err(error) => return Err(flow::Failure::reject(&error)),
        };
        Ok(output.insert(Product {
            tag: (),
            prefix,
            head,
            body,
        }))
    }

    pub fn finish<'d, Q: route::Own<'d, I, R>, I: Copy, R: Copy>(
        owner: Ready<'_, 'd, Q::Fields, Q::Codec, I, R, impl Copy>,
        part: <Q::Codec as flow::Codec<'d>>::Part,
    ) -> Q::Ready {
        let (_, id, fields, body) = owner.parts();
        Q::finish(fields, body, part, id)
    }

    pub fn request<
        'd,
        Q: route::Own<'d, I, R>,
        I: Copy,
        R: Copy,
        O: credit::Origin,
        E: credit::Evidence,
    >(
        loan: credit::Loan<Finished<'d, Q::Fields, Q::Codec, I, R>, O>,
        part: <Q::Codec as flow::Codec<'d>>::Part,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
    ) -> Q::Ready {
        let value = loan.value;
        let amount = body::Release::amount(&value.body);
        let request = Q::finish::<Credit<'d, Q::Codec>>(value.head, value.body, part, value.prefix);
        credit::Mutation::BuildReady.record(event);
        ledger.admit(amount, event);
        request
    }
}
