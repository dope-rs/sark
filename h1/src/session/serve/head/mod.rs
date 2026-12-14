mod execute;

use crate::{
    server::deadline,
    session::{self, Ready, Turn, serve},
    wire::{
        self,
        body::{Complete, Limit},
        read,
    },
};
use core::{borrow::BorrowMut as _, pin::Pin};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
pub(super) use execute::Execute;
use o3::{base::num, buffer::storage, mem::slot};
use sark_core::{
    body::{
        admit,
        flow::{self, Codec},
        ingress,
    },
    life::sequence,
    route::{self, field::query},
};
use sark_core::{
    http::{
        h1::{
            field,
            head::{self, request::Admitted},
        },
        payload::response::dispatch::route::PolicyOf,
    },
    request::{Fields, Read},
};

type Buffered<'s, 'd, R, ID, B, Parser, S, T> =
    serve::Selected<'s, serve::BufferedIn<'d, R, conn::Id<'d, ID>, B, Parser>, S, T>;

/// Static route selection and access to its existing application fields.
pub trait Head<'env, 'd, ID, W, L, const OP: usize>:
    session::Dispatch<'d, ID, W, L> + Sized
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    type Route;
    type Schema: route::Schema;
    type Queries: query::Plan<OP, Request = Self::Schema>;
    type Binding: query::Plan<0, Request = Self::Schema>;
    type Line;
    type Storage: read::Storage<Self::Schema, Self::Line>;
    type Admission: head::Admission;
    type State;
    type Output: PolicyOf;
    const LIMIT: Limit;

    fn run<'turn, 'i, 'c: 'i, 'f: 'i, 'step, 'a, 'w, const NEGOTIATE: bool>(
        self: Pin<&mut Self>,
        origin: serve::Fresh<'i, 'c, 'f>,
        params: <Self::Schema as route::Schema>::RawParams,
        fields: &mut serve::Query<<Self::Schema as Fields>::RawHeaders>,
        state: <Self::Request as session::Request>::Empty<'_>,
        scope: (&mut Turn<'_, 'd, Self, ID, W, L>, &mut L),
        native: Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'turn, 'd, Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
        wire::Failure: From<<Self::Admission as head::Admission>::Error>,
    {
        let mut permit = Self::Admission::default();
        let (end, head) = match field::Cursor::request::<
            Self::Schema,
            _,
            <Self::Storage as Read<Self::Schema>>::Layout,
            NEGOTIATE,
        >(
            &origin,
            128,
            Self::Output::METHOD,
            &mut fields.raw,
            &mut permit,
        ) {
            Ok(ready) => ready,
            Err(None) => return native.retain(scope.0, origin.into_source(), scope.1),
            Err(Some(cause)) => {
                return scope
                    .0
                    .reject(origin.into_source(), scope.1, (), cause, native);
            }
        };
        self.serve(
            serve::Parsed {
                origin,
                end,
                layout: head.layout,
                params,
                fields,
            },
            Admitted {
                layout: (),
                framing: head.framing,
                connection: head.connection,
                coding: head.coding,
            },
            permit,
            state,
            scope,
            native,
        )
    }

    fn serve<'turn, 'i, 'c: 'i, 'f: 'i, 'step, 'a, 'w>(
        self: Pin<&mut Self>,
        parsed: serve::RequestHead<'_, serve::Fresh<'i, 'c, 'f>, Self::Schema, Self::Storage>,
        head: Admitted<()>,
        permit: Self::Admission,
        state: <Self::Request as session::Request>::Empty<'_>,
        scope: (&mut Turn<'_, 'd, Self, ID, W, L>, &mut L),
        native: Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'turn, 'd, Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w;

    fn respond<
        'turn,
        'step,
        'a,
        'w,
        'q,
        const POLLED: bool,
        const Q: usize,
        const FAMILY: usize,
        const CONNECT: bool,
        R,
        B,
        Parser,
        E,
        Zip,
        P,
        S: slot::Shape,
        T: num::raw::Word,
    >(
        mut selected: Buffered<'_, 'd, R, ID, B, Parser, S, T>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        inputs: super::Resources<'env, 'q, Self::State, Zip, P, Q>,
        native: Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'turn, 'd, Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>>
    where
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        B: admit::Extent,
        E: From<ingress::Error>,
        wire::Failure: From<E>,
        Self: Head<'env, 'd, ID, W, L, OP, Schema = R, Storage = <R as route::Schema>::Head>,
        R: route::Schema<Head: read::Storage<R, Self::Line>>,
        P: serve::Reserve<'d, 'q, Q>,
        <R::Body as Codec<'d>>::Output<(), ()>: Execute<
                'env,
                'd,
                'step,
                'turn,
                Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
                POLLED,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                Self,
                Zip,
                P::Permit,
            >,
    {
        let turn = &mut *scope.turn;
        let life = &mut *scope.life;
        let exchange = selected.get_mut().prefix;
        let Some((complete, mut selected)) = super::resume::<B, Parser, E, R, _, _, S, T>(
            turn, selected, progress, input, life, exchange,
        ) else {
            return native.idle(turn, None, input, life, None);
        };
        let response = selected.get_mut().tag;
        let Some((head, body)) = serve::complete_parts::<B, Parser, R, _, _, S, T>(
            selected,
            complete.body_len,
            life,
            exchange,
            &mut turn.writer.output.reason,
        ) else {
            turn.writer.capture = Default::default();
            return native.idle(turn, None, input, life, None);
        };
        let prefix = match input.try_prefix(complete.consumed) {
            Ok(prefix) => prefix,
            Err(rejected) => {
                let (input, error) = rejected.into_parts();
                drop(body);
                drop(head);
                return turn.denied::<false, _, _, _, _>(
                    input,
                    life,
                    exchange,
                    (),
                    wire::Failure::Input(error.into()).into(),
                    native,
                );
            }
        };
        let target = match inputs.stream.reserve(inputs.quota) {
            Ok(permit) => permit,
            Err(reason) => {
                drop(body);
                drop(head);
                turn.writer.output.reason = Some(session::reject::<_, _, false>(
                    life,
                    exchange,
                    reason.into(),
                ));
                turn.writer.capture = Default::default();
                return native.idle(turn, None, prefix.into_parts().0, life, None);
            }
        };
        let mut value = match flow::Receiver::complete(body) {
            Ok(value) => value,
            Err(rejected) => {
                let (body, error) = rejected.into_parts();
                super::reject_decode::<false, POLLED, _, _>(
                    life,
                    exchange,
                    (body, head),
                    &error,
                    &mut turn.writer.output.reason,
                );
                turn.writer.capture = Default::default();
                drop(target);
                return native.idle(turn, None, prefix.into_parts().0, life, None);
            }
        };
        let message = super::Message {
            exchange,
            response,
            id: (),
        };
        let reply = <R::Body as Codec<'d>>::Output::<(), ()>::execute::<false, storage::Shared>(
            value.borrow_mut(),
            native,
            &head,
            turn,
            life,
            message,
            super::Resources {
                app: inputs.app,
                gzip: inputs.gzip,
                stream: target,
                quota: [],
            },
        );
        drop(value);
        let owner = <R::Head as read::Storage<R, Self::Line>>::release(head);
        <R::Body as Codec<'d>>::Output::<(), ()>::finish::<false, _>(
            reply,
            owner,
            Ok(prefix),
            0,
            scope,
            message,
        )
    }
}
