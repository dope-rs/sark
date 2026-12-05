use crate::{
    Cursor, View,
    session::{self, Completion, Empty, Full, Request, output},
    switch::Engine,
    wire::{self, head::Connection, output::Written, recv},
};
use core::{borrow::Borrow, convert::Infallible, mem, ops::ControlFlow};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::egress::exec,
        listener::conn::{self, write},
        wire::Spec,
    },
    net::link::egress::data,
};
use o3::buffer::{self, storage, write::Sink};
use sark_core::{
    life::{
        self, exchange,
        response::{Capture, Record},
        sequence,
    },
    manifold::Content,
};
use sark_http::{h1::head::line, payload::response::dispatch::Sync, request};

pub trait Seal<'input, 'cursor, 'fresh, const FRESH: bool> {
    type Wire: buffer::raw::Source;
    type Head: Borrow<line::Parts>;
    type Source;
    type Backing<'loan>: request::Source;

    fn head(&self) -> &Self::Head;
    fn input(&self) -> View<'_>;
    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, Self::Source);

    /// # Safety
    /// The encoded reply and the live request state belong to this turn.
    unsafe fn finish_guard<'out, 'a, 'w, 'd: 'a + 'w, ID, W, F, M, L>(
        self,
        state: *const impl Request,
        turn: &mut session::raw::Turn<
            '_,
            'd,
            impl output::Activity,
            L::Session,
            impl Engine<'d>,
            L::Response,
        >,
        life: &mut L,
        id: conn::Id<'d, ID>,
        consumed: usize,
        written: Written<
            'd,
            Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
            Full<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
            (Infallible, Infallible),
        >,
    ) -> Completion
    where
        Self: Sized,
        'cursor: 'input,
        'fresh: 'input,
        ID: Identity,
        W: Spec + 'd,
        F: data::raw::Payload<'d>,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    {
        let (input, source) = self.into_parts();
        let exchange = life.open(&mut turn.writer.output.session, id);
        life.observe(life::Event::HeadAdmitted(exchange));
        let mut native = match written {
            Written::Inline(native) => {
                session::commit_inline(
                    life,
                    &mut turn.writer.output.session,
                    exchange,
                    &mut turn.writer.capture,
                );
                if advance(turn, input, life, exchange, consumed, source).is_continue() {
                    return unsafe { turn.idle(state, input, native, life, id) };
                }
                native
            }
            Written::Fixed(mut native, body) => {
                session::commit_fixed(
                    life,
                    &mut turn.writer.output.session,
                    exchange,
                    &mut turn.writer.capture,
                    &body,
                );
                if advance(turn, input, life, exchange, consumed, source).is_continue() {
                    if Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err() {
                        return turn.complete(
                            input,
                            write::raw::Output::stage(native, body),
                            life,
                            id,
                        );
                    }
                    return unsafe { turn.idle(state, input, native, life, id) };
                }
                native
            }
            Written::External(native) => {
                if let Some(record) = Capture::<Sync>::record(&mut turn.writer.capture) {
                    let fact = mem::take(record);
                    session::copied(life, exchange, fact);
                    let (native, len, charge) = write::raw::Output::measure(native);
                    let linked = match fact {
                        Record::Linked => charge,
                        Record::Copied(_) | Record::None => Default::default(),
                    };
                    life.commit_link(
                        &mut turn.writer.output.session,
                        exchange,
                        len,
                        charge,
                        linked,
                    );
                    if advance(turn, input, life, exchange, consumed, source).is_continue() {
                        return turn.complete(input, native, life, id);
                    }
                    write::raw::Output::clear(native)
                } else {
                    if advance(turn, input, life, exchange, consumed, source).is_continue() {
                        return turn.complete(input, native, life, id);
                    }
                    write::raw::Output::clear(native)
                }
            }
            Written::Stream(_, (never, _)) => match never {},
            Written::Rejected(native, error) => {
                exchange.retire(life, life::Outcome::Rejected);
                life.diagnostic(&error);
                turn.writer.output.reason = Some(error.body());
                drop(source);
                native
            }
        };
        turn.writer.rewind(&mut native);
        unsafe { turn.idle(state, input, native, life, id) }
    }
}

impl<'input, 'cursor, 'fresh> Seal<'input, 'cursor, 'fresh, true>
    for line::Request<&'input mut Cursor<'cursor, 'fresh>>
{
    type Wire = &'input mut Cursor<'cursor, 'fresh>;
    type Head = Self;
    type Source = ();
    type Backing<'loan> = &'loan [u8];

    fn head(&self) -> &Self {
        self
    }

    fn input(&self) -> View<'_> {
        self.owner().view()
    }

    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, ()) {
        (self.into_source(), ())
    }
}

impl<'input, 'cursor, 'fresh, S> Seal<'input, 'cursor, 'fresh, false>
    for (S, &'input mut Cursor<'cursor, 'fresh>)
where
    S: Borrow<line::Parts>,
{
    type Wire = recv::Buffer;
    type Head = S;
    type Source = S;
    type Backing<'loan> = storage::Shared;

    fn head(&self) -> &S {
        &self.0
    }

    fn input(&self) -> View<'_> {
        self.1.view()
    }

    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, S) {
        (self.1, self.0)
    }
}

fn advance<'d, ID: Identity, L: sequence::Mode<conn::Id<'d, ID>>, Source>(
    turn: &mut session::raw::Turn<
        '_,
        'd,
        impl output::Activity,
        L::Session,
        impl Engine<'d>,
        L::Response,
    >,
    input: &mut Cursor<'_, '_>,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    consumed: usize,
    source: Source,
) -> ControlFlow<()> {
    exchange.retire(life, life::Outcome::Rejected);
    let result = input.advance(consumed);
    turn.receive.ranges.clear();
    if let Err(error) = result {
        let failure = wire::Failure::Input(error);
        life.diagnostic(&failure);
        turn.writer.output.reason = Some(failure.body());
        drop(source);
        return ControlFlow::Break(());
    }
    turn.writer.connection = Connection::Close;
    drop(source);
    turn.writer.capture = Default::default();
    ControlFlow::Continue(())
}
