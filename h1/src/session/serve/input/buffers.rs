use crate::{
    session::serve,
    wire::{self, parsing::Rejection},
};
use o3::{base::cell::region, buffer::storage, mem::slot};
use sark_core::{
    body::{self, admit, credit, flow},
    route,
};
use sark_http::request;

pub trait Buffering<'d, Q: route::Schema>: Sized {
    type Codec: flow::Codec<'d>;
    type Fields;
    type Id: Copy;
    type Account;
    type Parts: Default;

    fn initialize<'s, 'i, const BUILD: bool, B: admit::Extent, E: credit::Evidence>(
        output: slot::Vacant<'s, serve::Open<'d, Q, Self, B>, region::Identity<'i>>,
        partial: serve::Partial<'_, 'd, Self::Codec, B>,
        head: serve::HeadData<Q, storage::Shared>,
        id: Self::Id,
        event: E,
    ) -> serve::StartResult<'s, 'i, 'd, Q, Self, B>;
}

pub(super) fn start<'s, 'i, 'd, Q, P, C, B: admit::Extent>(
    output: slot::Vacant<'s, serve::Open<'d, Q, P, B>, region::Identity<'i>>,
    partial: serve::Partial<'_, 'd, C, B>,
    head: P::Fields,
    id: P::Id,
    mut event: impl credit::Evidence,
) -> serve::StartResult<'s, 'i, 'd, Q, P, B>
where
    Q: route::Schema,
    C: flow::Buffer<'d>,
    P: Buffering<'d, Q, Codec = C, Account = (), Parts = C::Parts>,
{
    let mut request = region::Seed::scope(&mut (), |seed, ()| {
        let (fields, body, join) = output.fields(seed);
        let receiver = flow::Receiver::start(body, partial.scan, partial.track);
        join.insert((), id, fields.insert(head), receiver)
    });
    if let Err(failure) = serve::append(partial.pages, &mut request.get_mut().body, &mut event) {
        serve::discard(request.into(), &mut event);
        return Err(Rejection::Failed(failure));
    }
    Ok((request, (), false))
}

impl<'d, Q: route::Own<'d, Codec = ()>> Buffering<'d, Q> for () {
    type Codec = ();
    type Fields = Q::Fields;
    type Id = request::Id<'d>;
    type Account = ();
    type Parts = ();

    fn initialize<'s, 'i, const BUILD: bool, B: admit::Extent, E: credit::Evidence>(
        output: slot::Vacant<'s, serve::Open<'d, Q, Self, B>, region::Identity<'i>>,
        partial: serve::Partial<'_, 'd, Self::Codec, B>,
        head: serve::HeadData<Q, storage::Shared>,
        id: Self::Id,
        event: E,
    ) -> serve::StartResult<'s, 'i, 'd, Q, Self, B> {
        let fields = Q::fields(head, id)
            .map_err(|error| Rejection::Close(wire::Failure::Route(Q::reject(error)).reason()))?;
        start::<Q, Self, _, _>(output, partial, fields, id, event)
    }
}

impl<'d, Q: route::Own<'d>> Buffering<'d, Q> for credit::Single {
    type Codec = Q::Codec;
    type Fields = Q::Fields;
    type Id = request::Id<'d>;
    type Account = credit::Single;
    type Parts = serve::Credit<'d, Q::Codec>;

    fn initialize<'s, 'i, const BUILD: bool, B: admit::Extent, E: credit::Evidence>(
        output: slot::Vacant<'s, serve::Open<'d, Q, Self, B>, region::Identity<'i>>,
        partial: serve::Partial<'_, 'd, Self::Codec, B>,
        head: serve::HeadData<Q, storage::Shared>,
        id: Self::Id,
        mut event: E,
    ) -> serve::StartResult<'s, 'i, 'd, Q, Self, B> {
        let serve::Partial { pages, scan, track } = partial;
        let fields = Q::fields(head, id)
            .map_err(|error| Rejection::Close(wire::Failure::Route(Q::reject(error)).reason()))?;
        let mut request = region::Seed::scope(&mut (), |seed, ()| {
            let (head, body, join) = output.fields(seed);
            let receiver =
                <Q::Codec as flow::Codec<'d>>::open_scan::<(), (), Self::Parts, B>(id, scan, track);
            join.insert((), id, head.insert(fields), body.insert(receiver))
        });
        let outcome = credit::Single::borrow(request.get_mut(), |mut loan, mut ledger| {
            let limits = credit::Limits::new(loan.bound(), body::DEFAULT_MAX_REQUEST_CHUNKS);
            flow::Ingress::<'d, serve::BodyBuffer<'d, Q::Codec>>::push_to(
                pages,
                &mut loan,
                &mut ledger,
                &mut event,
                limits,
                (),
            )
            .map_err(serve::Input::rejected)?;
            serve::Input::build::<BUILD, _, _, _>(loan, &mut ledger, &mut event)
        });
        match outcome {
            Ok(work) => Ok((request, credit::Single::NEW, work)),
            Err(reason) => {
                serve::abandon_task(request.into(), event);
                Err(reason)
            }
        }
    }
}
