mod readhead;

use crate::{
    Cursor, View,
    session::{self, Completion, Request, output::Activity},
    switch::Engine,
    wire::{self, head::Connection, output},
};
use core::{borrow::Borrow, convert::Infallible, mem, ops::ControlFlow};
use dope::manifold::network::conn::setup::Native;
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::egress::exec,
        listener::conn::{self, write},
        wire::Spec,
    },
    net::link::egress::data,
};
use o3::buffer::{self, write::Sink};
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};
use sark_core::manifold::Content;
use sark_http::{h1::head::line, payload::response::dispatch::Sync, request};

/// # Safety
/// `input` borrows the unchanged bytes of the cursor returned by `into_parts`.
/// Consuming the origin must leave those bytes in that cursor's ownership.
pub unsafe trait Seal<'input, 'cursor, 'fresh> {
    type Wire: buffer::raw::Source;
    type Head: Borrow<line::Parts>;
    type Source;
    type Backing<'loan>: request::Source;

    fn head(&self) -> &Self::Head;
    fn input(&self) -> View<'_>;
    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, Self::Source);

    /// # Safety
    /// The reply and any retained body belong to this exact output and request state.
    unsafe fn finish_guard<'turn, 'd, ID, W, F, M, L>(
        self,
        state: *const impl Request,
        turn: &mut session::raw::Turn<
            '_,
            'd,
            impl Activity,
            L::Session,
            impl Engine<'d>,
            L::Response,
            conn::Id<'d, ID>,
        >,
        life: &mut L,
        consumed: usize,
        mut native: session::Slot<
            '_,
            'turn,
            '_,
            '_,
            'd,
            ID,
            W,
            Content<'d, F>,
            L::TransportTag,
            M,
            impl Native<'d>,
        >,
        written: output::raw::Written<'d, (Infallible, Infallible)>,
    ) -> Completion<'turn, 'd>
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
        let exchange = life.open(&mut turn.writer.output.session, turn.id);
        life.observe(life::Event::HeadAdmitted(exchange));
        let mut native = match written {
            output::raw::Written::Inline => {
                session::commit_bytes(
                    life,
                    &mut turn.writer.output.session,
                    exchange,
                    &mut turn.writer.capture,
                    None,
                );
                if advance(turn, input, life, exchange, consumed, source).is_continue() {
                    return turn.idle(unsafe { &*state }, input, native, life, None);
                }
                native
            }
            output::raw::Written::Fixed(body) => {
                session::commit_bytes(
                    life,
                    &mut turn.writer.output.session,
                    exchange,
                    &mut turn.writer.capture,
                    Some(body.len()),
                );
                if advance(turn, input, life, exchange, consumed, source).is_continue() {
                    if Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err() {
                        return turn.complete(input, write::raw::Turn::stage(native, body), life);
                    }
                    return turn.idle(unsafe { &*state }, input, native, life, None);
                }
                native
            }
            output::raw::Written::External(()) => {
                // SAFETY: the guard reply retained its body in this output.
                let native = unsafe { write::raw::Staged::take_body(native) };
                if let Some(record) = Capture::<Sync>::record(&mut turn.writer.capture) {
                    let fact = mem::take(record);
                    session::copied(life, exchange, fact);
                    let (native, len, charge) = write::raw::Staged::measure(native);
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
                        return turn.complete(input, native, life);
                    }
                    write::raw::Staged::clear(native)
                } else {
                    if advance(turn, input, life, exchange, consumed, source).is_continue() {
                        return turn.complete(input, native, life);
                    }
                    write::raw::Staged::clear(native)
                }
            }
            output::raw::Written::Stream((never, _)) => match never {},
            output::raw::Written::Rejected(error) => {
                exchange.retire(life, life::Outcome::Rejected);
                life.diagnostic(&error);
                turn.writer.output.reason = Some(error.body());
                drop(source);
                native
            }
        };
        turn.writer.rewind(native.get_mut());
        turn.idle(unsafe { &*state }, input, native, life, None)
    }
}

// SAFETY: the request owns the cursor and lends its bytes directly.
unsafe impl<'input, 'cursor, 'fresh> Seal<'input, 'cursor, 'fresh>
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

fn advance<'d, ID: Identity, L: sequence::Mode<conn::Id<'d, ID>>, Source>(
    turn: &mut session::raw::Turn<
        '_,
        'd,
        impl Activity,
        L::Session,
        impl Engine<'d>,
        L::Response,
        conn::Id<'d, ID>,
    >,
    input: &mut Cursor<'_, '_>,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    consumed: usize,
    source: Source,
) -> ControlFlow<()> {
    exchange.retire(life, life::Outcome::Rejected);
    let result = input.advance(consumed);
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
