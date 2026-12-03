use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, pin::Pin};

use dope::{
    core::{
        driver::Seed,
        driver::{self, route},
    },
    manifold::{
        app::receive,
        network::{
            conn::egress::{self, exec},
            listener::{
                conn,
                conn::write::{self, End, body, error},
                handler::{Application, failures},
            },
            wire::Identity,
        },
    },
};
use dope_test::harness::signals::Gate;
use o3::buffer::{
    bytes::TryRetain,
    resident::bound,
    storage::{self, range},
};
use sark_core::manifold::Content;
use sark_h1::switch::{self, Engine};
use sark_http::{h1::switch::Kind, payload::fixed};

const SWITCH_LEN: usize = 1024 * 1024;
pub static SWITCH_BYTES: [u8; SWITCH_LEN] = [b'S'; SWITCH_LEN];

#[derive(Default)]
pub struct Facts {
    pub raw: Cell<Vec<u8>>,
    pub owner: Cell<Option<u8>>,
    pub first: Cell<Option<u8>>,
    pub raw_owner: Cell<Option<Result<u8, (u8, u8)>>>,
    pub mode: Cell<Option<switch::Mode>>,
    pub replaced: Cell<bool>,
    pub error: Cell<Option<Error>>,
}

pub enum Error {
    Output(error::Admission),
    Stage(switch::Error<Staged>),
    Publish(body::Failure),
    Retain(storage::AllocError),
    Project(range::Error),
    Attach(switch::Mode<Kind, Infallible>),
}

pub struct Staged {
    owner: u8,
    tail: Option<storage::Shared>,
}

type Native<'a, 'w, 'd, ID> =
    conn::Ctx<'a, 'w, 'd, ID, Identity, Content<'d>, (), exec::Guaranteed<bound::Unbounded>>;

pub struct App<'a> {
    pub sent: Gate,
    pub moved: Gate,
    pub closed: Gate,
    pub facts: &'a Facts,
}

impl App<'_> {
    fn absorb_raw(&self, bytes: &[u8]) {
        if !bytes.is_empty() {
            let mut raw = self.facts.raw.take();
            raw.extend_from_slice(bytes);
            self.facts.raw.set(raw);
        }
    }

    fn try_receive<'w, 'd: 'w, ID: route::Identity, R: TryRetain>(
        &self,
        state: &mut switch::Enabled<Staged>,
        native: &mut Native<'_, 'w, 'd, ID>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Error> {
        if let Ok(raw) = state.raw() {
            self.facts.raw_owner.set(match self.facts.raw_owner.get() {
                None => Some(Ok(raw.owner)),
                Some(Ok(first)) if first != raw.owner => Some(Err((first, raw.owner))),
                observed => observed,
            });
            self.absorb_raw(chunk.as_ref());
            native.close_after();
            return Ok(());
        }
        self.facts.first.set(chunk.as_ref().first().copied());
        let length = chunk.as_ref().len();
        let mut output = MaybeUninit::uninit();
        let output = write::raw::Output::try_new(native, driver, &mut output).map_err(Error::Output)?;
        state
            .try_stage(switch::Transition::new(
                Kind::Connect,
                Staged {
                    owner: 7,
                    tail: None,
                },
            ))
            .map_err(Error::Stage)?;
        let output = write::raw::Output::stage(output, fixed::Body::new(&SWITCH_BYTES));
        write::raw::Output::try_publish(output, (), End::Open).map_err(Error::Publish)?;
        let retained = chunk.try_retain().map_err(Error::Retain)?;
        let tail = match retained.project(1..length) {
            Ok(tail) => tail,
            Err(error) => return Err(Error::Project(error.discard())),
        };
        let staged = state.staged_mut().map_err(Error::Attach)?;
        if staged.tail.replace(tail).is_some() {
            self.facts.replaced.set(true);
        }
        self.sent.hit();
        Ok(())
    }
}

impl<'w, 'observe: 'd, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for App<'observe> {
    type Conn = switch::Enabled<Staged>;
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = Content<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::Unbounded>;
    type Input = receive::Coupled<true>;
    const NOTIFY: bool = true;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(switch::Enabled::default())
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
        pending: egress::Pending,
    ) -> bool {
        matches!(state.mode(), switch::Mode::Switching(_))
            || matches!(pending, egress::Pending::Present)
    }

    fn close(self: Pin<&mut Self>, _: &mut Self::Conn, _: conn::Id<'d, ID>) {
        self.get_mut().closed.hit();
    }

    fn send(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        native: Native<'_, 'w, 'd, ID>,
        _: &mut driver::Local<'d>,
    ) {
        let Ok(_drained) = native.try_drain() else {
            return;
        };
        let this = self.get_mut();
        if let Some(staged) = state.commit() {
            if let Some(tail) = staged.tail.take() {
                this.absorb_raw(tail.as_ref());
            }
            this.facts.owner.set(Some(staged.owner));
            this.facts.mode.set(Some(state.mode()));
            this.moved.hit();
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut native: Native<'_, 'w, 'd, ID>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        match this.try_receive(state, &mut native, chunk, driver) {
            Ok(()) => receive::Outcome::Continue,
            Err(error) => {
                this.facts
                    .error
                    .set(this.facts.error.take().or(Some(error)));
                receive::Outcome::CloseAfter
            }
        }
    }
}
