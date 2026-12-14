mod readhead;
mod sealed;
pub(in crate::session::serve::seal) use sealed::Sealed;

use crate::{
    Cursor, View,
    session::{self, Completion, Request, output::Activity, serve::Turn},
    switch::Engine,
    wire::{self, head::Connection, output},
};
use core::{borrow::Borrow, convert::Infallible, mem::take, ops::ControlFlow};
use dope::{
    core::driver::route::Identity,
    manifold::network::listener::conn::{self, write},
};
use o3::buffer::{
    self,
    resident::bound,
    write::{Sink, consume::Consume as _},
};
use sark_core::http::{h1::head::line, payload::response::dispatch::Sync};
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};

pub trait Seal<'input, 'cursor, 'fresh>: Sealed {
    type Wire: buffer::raw::Source;
    type Head: Borrow<line::Parts>;
    type Source;

    fn head(&self) -> &Self::Head;
    fn input(&self) -> View<'_>;
    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, Self::Source);

    fn finish_guard<'turn, 'd, X, G, L, R: Request>(
        self,
        turn: &mut Turn<
            '_,
            'd,
            impl Activity,
            L::Session,
            impl Engine<'d>,
            L::Response,
            conn::Id<'d, X::Id>,
        >,
        life: &mut L,
        consumed: usize,
        written: output::Written<
            'd,
            (Infallible, Infallible),
            session::Slot<'_, 'turn, '_, '_, 'd, X, G>,
        >,
    ) -> Completion<'turn, 'd>
    where
        Self: Sized,
        'cursor: 'input,
        'fresh: 'input,
        X: conn::Spec<'d, Tag: Default + 'd>,
        G: bound::Bound,
        &'d [u8]: Into<X::Body>,
        L: sequence::Mode<conn::Id<'d, X::Id>, TransportTag = X::Tag>,
    {
        let (input, source) = self.into_parts();
        let exchange = life.open(&mut turn.writer.output.session, turn.id);
        life.observe(life::Event::HeadAdmitted(exchange));
        let mut native = match written {
            output::Written::Inline(native, _) => {
                session::commit_bytes(
                    life,
                    &mut turn.writer.output.session,
                    exchange,
                    &mut turn.writer.capture,
                    None,
                );
                if advance(turn, input, life, exchange, consumed, source).is_continue() {
                    return turn.idle(None::<&R>, input, native, life, None);
                }
                native
            }
            output::Written::Fixed(mut native, body) => {
                session::commit_bytes(
                    life,
                    &mut turn.writer.output.session,
                    exchange,
                    &mut turn.writer.capture,
                    Some(body.len()),
                );
                if advance(turn, input, life, exchange, consumed, source).is_continue() {
                    if Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err() {
                        let staged = write::Turn::stage(native, body.as_slice());
                        return turn.complete(input, staged, life);
                    }
                    return turn.idle(None::<&R>, input, native, life, None);
                }
                native
            }
            output::Written::External(native) => {
                if let Some(record) = Capture::<Sync>::record(&mut turn.writer.capture) {
                    let fact = take(record);
                    session::copied(life, exchange, fact);
                    let (measured, len, charge) = write::Staged::measure(native);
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
                    match advance(turn, input, life, exchange, consumed, source) {
                        ControlFlow::Continue(()) => return turn.complete(input, measured, life),
                        ControlFlow::Break(()) => write::Staged::clear(measured),
                    }
                } else {
                    match advance(turn, input, life, exchange, consumed, source) {
                        ControlFlow::Continue(()) => return turn.complete(input, native, life),
                        ControlFlow::Break(()) => write::Staged::clear(native),
                    }
                }
            }
            output::Written::Stream(_, (never, _)) => match never {},
            output::Written::Rejected(native, error) => {
                exchange.retire(life, life::Outcome::Rejected);
                life.diagnostic(&error);
                turn.writer.output.reason = Some(error.reason());
                drop(source);
                native
            }
        };
        turn.writer.rewind(native.get_mut());
        turn.idle(None::<&R>, input, native, life, None)
    }
}

impl<'input, 'cursor, 'fresh> Seal<'input, 'cursor, 'fresh>
    for line::Request<&'input mut Cursor<'cursor, 'fresh>>
{
    type Wire = &'input mut Cursor<'cursor, 'fresh>;
    type Head = Self;
    type Source = ();

    fn head(&self) -> &Self {
        self
    }

    fn input(&self) -> View<'_> {
        match &**self.owner() {
            Cursor::Borrowed((_, bytes)) => View::Borrowed(bytes),
            Cursor::Buffered(source) => View::Buffered(buffer::View::new(&**source)),
        }
    }

    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, ()) {
        (self.into_source(), ())
    }
}

fn advance<'d, ID: Identity, L: sequence::Mode<conn::Id<'d, ID>>, Source>(
    turn: &mut Turn<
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
    if let Err(error) = input.try_consume(consumed) {
        let failure = wire::Failure::Input(error.into());
        life.diagnostic(&failure);
        turn.writer.output.reason = Some(failure.reason());
        drop(source);
        return ControlFlow::Break(());
    }
    turn.writer.connection = Connection::Close;
    drop(source);
    turn.writer.capture = Default::default();
    ControlFlow::Continue(())
}
