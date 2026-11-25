use std::ops;

use o3::buffer::{bytes::scope, resident, segments::Shape, storage};
use sark_http::{
    field::metadata::{packed, section::storage::{Bytes, Scope}},
    request,
    request::{Id, Layout, Source},
};

use crate::{
    body,
    request::{BindError, Head, Parts, Retained, frame::proof},
    route,
};

pub trait Bind: request::raw::Bind {
    /// # Safety
    /// `self` and all ranges must satisfy [`request::raw::Bind::try_bind`]'s native decoder,
    /// closed policy, and exact original field-range requirements.
    unsafe fn try_head<P: proof::Proof>(
        self,
        path: Option<ops::Range<usize>>,
        path_len: Option<usize>,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
    ) -> Result<Head<Self::Owner, P>, BindError> {
        // SAFETY: the caller preserves the exact native head and field ranges.
        let bound = unsafe { request::raw::Bind::try_bind(self, path, path_len, pseudo, host) }
            .map_err(BindError::Layout)?;
        Head::try_bound(bound)
    }
}

impl<H: request::raw::Bind> Bind for H {}

/// A parsed schema bound to the immutable request that produced its fields.
pub struct Parsed<H, R: route::Schema> {
    owner: H,
    params: R::RawParams,
    headers: R::RawHeaders,
}

pub trait Projection<R: route::Schema>: sealed::Projection {
    type Data<O: Source>;
    type Selection<'id>;
    type Source<'req, 'id: 'req>: scope::Source<Selection = Self::Selection<'id>>;

    fn borrow<O: Source>(head: &Self::Data<O>) -> Self::Data<&[u8]>;
    fn retained(head: &Self::Data<storage::Shared>) -> usize;
    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared>;

    fn bind<'id, O: Scope>(
        head: Self::Data<O>,
        identity: scope::Owner<'id, ()>,
    ) -> Self::Data<O::Scoped<'id>>;

    fn unbind<'id, O: Scope>(head: Self::Data<O::Scoped<'id>>) -> Self::Data<O>;

    fn source<'req, 'id: 'req, O: Scope>(
        head: &'req Self::Data<O::Scoped<'id>>,
    ) -> Self::Source<'req, 'id>;

    fn resolve<'id, O: Scope>(
        head: Self::Data<O::Scoped<'id>>,
        selected: Self::Selection<'id>,
    ) -> storage::Shared;
}

pub trait Read<R: route::Schema>: Projection<R> {
    type Input<O: Source>;

    fn read<O: Source>(input: Self::Input<O>) -> Self::Data<O>;
    fn project<O: Source>(head: Parsed<Head<O, R::Frame>, R>) -> Self::Data<O>;
    fn view<O: Source>(head: &Parsed<Head<O, R::Frame>, R>) -> Self::Data<&[u8]>;
}

pub enum Wire {}
pub struct Values<T>(std::marker::PhantomData<T>);

mod sealed {
    pub trait Projection {}
    impl Projection for super::Wire {}
    impl Projection for sark_http::field::metadata::packed::Decoded {}
    impl<T> Projection for super::Values<T> {}
}

impl<R: route::Schema> Read<R> for Wire {
    type Input<O: Source> = Parsed<Head<O, R::Frame>, R>;

    fn read<O: Source>(input: Self::Input<O>) -> Self::Data<O> {
        input
    }

    fn project<O: Source>(head: Parsed<Head<O, R::Frame>, R>) -> Self::Data<O> {
        head
    }

    fn view<O: Source>(head: &Parsed<Head<O, R::Frame>, R>) -> Self::Data<&[u8]> {
        head.borrow()
    }
}

impl<R: route::Schema> Projection<R> for Wire {
    type Data<O: Source> = Parsed<Head<O, R::Frame>, R>;
    type Selection<'id> = scope::Range<'id>;
    type Source<'req, 'id: 'req> = scope::View<'req, 'id>;

    fn borrow<O: Source>(head: &Self::Data<O>) -> Self::Data<&[u8]> {
        head.borrow()
    }

    fn retained(head: &Self::Data<storage::Shared>) -> usize {
        head.owner.as_ref().len()
    }

    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared> {
        head.retain()
    }

    fn bind<'id, O: Scope>(
        head: Self::Data<O>,
        identity: scope::Owner<'id, ()>,
    ) -> Self::Data<O::Scoped<'id>> {
        let Parsed { owner, params, headers } = head;
        let Head { owner, target, authority, route } = owner;
        Parsed {
            owner: Head {
                owner: O::bind(owner, identity),
                target,
                authority,
                route,
            },
            params,
            headers,
        }
    }

    fn unbind<'id, O: Scope>(head: Self::Data<O::Scoped<'id>>) -> Self::Data<O> {
        let Parsed { owner, params, headers } = head;
        let Head { owner, target, authority, route } = owner;
        Parsed {
            owner: Head {
                owner: O::unbind(owner),
                target,
                authority,
                route,
            },
            params,
            headers,
        }
    }

    fn source<'req, 'id: 'req, O: Scope>(
        head: &'req Self::Data<O::Scoped<'id>>,
    ) -> scope::View<'req, 'id> {
        O::source(&head.owner.owner)
    }

    fn resolve<'id, O: Scope>(
        head: Self::Data<O::Scoped<'id>>,
        selected: scope::Range<'id>,
    ) -> storage::Shared {
        let owner: scope::Owner<'id, storage::Shared> = head.owner.owner.into();
        owner.project(selected)
    }
}

impl<R: route::Schema<Frame = proof::Maybe, RawParams = ()>, T: From<R::RawHeaders> + Copy>
    Read<R> for Values<T>
{
    type Input<O: Source> = R::RawHeaders;

    fn read<O: Source>(input: R::RawHeaders) -> T {
        T::from(input)
    }

    fn project<O: Source>(head: Parsed<Head<O, R::Frame>, R>) -> T {
        let projected = <Self as Read<R>>::read::<O>(head.headers);
        drop(head);
        projected
    }

    fn view<O: Source>(head: &Parsed<Head<O>, R>) -> T {
        T::from(*head.headers())
    }
}

impl<R: route::Schema<Frame = proof::Maybe, RawParams = ()>, T: From<R::RawHeaders> + Copy>
    Projection<R> for Values<T>
{
    type Data<O: Source> = T;
    type Selection<'id> = std::convert::Infallible;
    type Source<'req, 'id: 'req> = ();

    fn borrow<O: Source>(head: &T) -> T {
        *head
    }

    fn retained(_: &T) -> usize {
        0
    }

    fn retain(head: T) -> T {
        head
    }

    fn bind<'id, O: Scope>(head: T, _: scope::Owner<'id, ()>) -> T {
        head
    }

    fn unbind<'id, O: Scope>(head: T) -> T {
        head
    }

    fn source<'req, 'id: 'req, O: Scope>(_: &'req T) {}

    fn resolve<'id, O: Scope>(_: T, selected: std::convert::Infallible) -> storage::Shared {
        match selected {}
    }
}

impl<R: route::Schema> Projection<R> for packed::Decoded {
    type Data<O: Source> = Head<packed::Decoded<O>, R::Frame>;
    type Selection<'id> = scope::Range<'id>;
    type Source<'req, 'id: 'req> = scope::View<'req, 'id>;

    fn borrow<O: Source>(head: &Self::Data<O>) -> Self::Data<&[u8]> {
        Head {
            owner: head.owner.borrow(),
            target: head.target,
            authority: head.authority,
            route: head.route,
        }
    }

    fn retained(head: &Self::Data<storage::Shared>) -> usize {
        head.owner.as_bytes().len()
    }

    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared> {
        Head {
            owner: head.owner.retain(),
            target: head.target,
            authority: head.authority,
            route: head.route,
        }
    }

    fn bind<'id, O: Scope>(
        head: Self::Data<O>,
        identity: scope::Owner<'id, ()>,
    ) -> Self::Data<O::Scoped<'id>> {
        Head {
            owner: <packed::Decoded<O> as Scope>::bind(head.owner, identity),
            target: head.target,
            authority: head.authority,
            route: head.route,
        }
    }

    fn unbind<'id, O: Scope>(head: Self::Data<O::Scoped<'id>>) -> Self::Data<O> {
        Head {
            owner: <packed::Decoded<O> as Scope>::unbind(head.owner),
            target: head.target,
            authority: head.authority,
            route: head.route,
        }
    }

    fn source<'req, 'id: 'req, O: Scope>(
        head: &'req Self::Data<O::Scoped<'id>>,
    ) -> scope::View<'req, 'id> {
        <packed::Decoded<O> as Scope>::source(&head.owner)
    }

    fn resolve<'id, O: Scope>(
        head: Self::Data<O::Scoped<'id>>,
        selected: scope::Range<'id>,
    ) -> storage::Shared {
        let owner: scope::Owner<'id, storage::Shared> = head.owner.into();
        owner.project(selected)
    }
}

impl<O: Source, F: proof::Proof, R: route::Schema<Frame = F>> Parsed<Head<O, F>, R> {
    /// # Safety
    /// `layout` must be valid for the exact bytes retained by `owner`, and both field sets must be produced by `R` from those bytes.
    /// Replacing the owner must preserve the complete head bytes and their offsets.
    pub unsafe fn try_bind(
        owner: O,
        layout: Layout,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Result<Self, BindError> {
        // SAFETY: the caller carries the admitted layout with its exact owner.
        let owner = unsafe { Head::try_parts(owner, layout) }?;
        // SAFETY: the same owner retains both schema field sets' byte origin.
        Ok(unsafe { Self::new(owner, params, headers) })
    }

    /// # Safety
    /// Both field sets must be produced by `R` from this exact head.
    pub const unsafe fn new(
        owner: Head<O, F>,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Self {
        Self {
            owner,
            params,
            headers,
        }
    }

    pub fn borrow(&self) -> Parsed<Head<&[u8], F>, R> {
        Parsed {
            owner: self.owner.borrow(),
            params: self.params,
            headers: self.headers,
        }
    }
}

impl<H, R: route::Schema> Parsed<H, R> {
    pub const fn owner(&self) -> &H {
        &self.owner
    }

    pub fn into_owner(self) -> H {
        self.owner
    }

    pub const fn params(&self) -> &R::RawParams {
        &self.params
    }

    pub const fn headers(&self) -> &R::RawHeaders {
        &self.headers
    }
}

impl<F: proof::Proof, R: route::Schema<Frame = F>> Parsed<Head<Bytes, F>, R> {
    pub fn retain(self) -> Parsed<Head<storage::Shared, F>, R> {
        Parsed {
            owner: self.owner.retain(),
            params: self.params,
            headers: self.headers,
        }
    }
}

impl<F: proof::Proof, R: route::Schema<Frame = F>> Parsed<Head<storage::Shared, F>, R> {
    pub fn with_id<'d>(self, id: Id<'d>) -> Parsed<Parts<'d, F>, R> {
        Parsed {
            owner: Parts::from_head(id, self.owner),
            params: self.params,
            headers: self.headers,
        }
    }
}

impl<'d, F: proof::Proof, R: route::Schema<Frame = F>> Parsed<Parts<'d, F>, R> {
    pub fn with_body(self, body: body::Body<Shape<resident::Shared<'d>>>) -> Parsed<Retained<'d, F>, R> {
        Parsed {
            owner: Retained {
                parts: self.owner,
                body,
            },
            params: self.params,
            headers: self.headers,
        }
    }
}

impl<'d, F: proof::Proof, R: route::Schema<Frame = F>> Parsed<Retained<'d, F>, R> {
    pub fn into_parts(self) -> (Parsed<Parts<'d, F>, R>, body::Body<Shape<resident::Shared<'d>>>) {
        let (parts, body) = self.owner.into_parts();
        (
            Parsed {
                owner: parts,
                params: self.params,
                headers: self.headers,
            },
            body,
        )
    }
}

