use std::marker::PhantomData;

use o3::buffer::resident::bound::Unbounded;

use crate::{
    h1::{self, codec::numbers},
    payload::{
        self, fixed,
        response::{
            dispatch::{self, route::PolicyOf},
            headers,
            status::{self, Code},
        },
    },
};

/// An input-independent response whose fields and body are admitted constants.
pub trait Spec: headers::Fields + PolicyOf {
    const STATUS: Code;
    const BODY: &'static [u8];
    const HEAD: Head<'static, Reply<Self>>;
}

pub struct Reply<D>(PhantomData<fn() -> D>);

impl<D: Spec> Reply<D> {
    pub const VALUE: Self = Self(PhantomData);
}

impl<S: Spec> status::Constant for Reply<S> {
    const CODE: Code = S::STATUS;
}

impl<'req, 'd, Ranges: Copy + 'd, D, S: Spec> dispatch::Emit<'req, 'd, D, Ranges> for Reply<S> {
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = Unbounded;
    const BODY: payload::Kind = payload::Kind::Inline;
    const MAX_LEN: usize = S::BODY.len();
    const DECLARED: Option<Head<'d, Self>> = Some(S::HEAD);

    fn consume<W: dispatch::Transaction<'req, 'd, dispatch::Never, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        writer.fixed::<Self, _, _>((), PhantomData::<S>, fixed::Body::new(S::BODY))
    }
}

/// Immutable HTTP/1 framing for the exact declared reply.
pub struct Head<'a, R> {
    status: Code,
    prefix: &'a [u8],
    body: &'a [u8],
    reply: PhantomData<fn() -> R>,
}

impl<D: Spec> Head<'_, Reply<D>> {
    const LENGTH: ([u8; 20], usize) = numbers::decimal_length(D::BODY.len());
    const PARTS: [&'static [u8]; 9] = [
        b" ",
        &D::STATUS.as_bytes(),
        b" ",
        match D::STATUS.reason() {
            Some(reason) => reason.as_bytes(),
            None => b"",
        },
        b"\r\n",
        <D::Lines as headers::Sequence<D>>::GROUP.wire(),
        h1::CONTENT_LENGTH,
        Self::LENGTH.0.split_at(Self::LENGTH.1).1,
        b"\r\n",
    ];
    pub const LEN: usize = {
        let mut len = 0;
        let mut i = 0;
        while i < Self::PARTS.len() {
            len += Self::PARTS[i].len();
            i += 1;
        }
        len
    };

    pub const fn new<const N: usize>() -> Self {
        let bytes = &const {
            assert!(N == Self::LEN, "length");
            let mut bytes = [0; N];
            let mut rest = bytes.as_mut_slice();
            let mut i = 0;
            while i < Self::PARTS.len() {
                let part = Self::PARTS[i];
                let (dst, next) = rest.split_at_mut(part.len());
                dst.copy_from_slice(part);
                rest = next;
                i += 1;
            }
            bytes
        };
        Self {
            status: D::STATUS,
            prefix: bytes,
            body: D::BODY,
            reply: PhantomData,
        }
    }
}

impl<'a, R> Head<'a, R> {
    pub fn parts(&self) -> (Code, &'a [u8], &'a [u8]) {
        (self.status, self.prefix, self.body)
    }
}
