use crate::common::Content;
use dope::manifold::network::listener::native;
use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, ops::ControlFlow, pin::Pin};

use dope::{
    core::{
        driver::Seed,
        driver::{self, route},
    },
    manifold::{
        app::receive,
        network::{
            conn::{
                Stated,
                egress::{self, exec},
            },
            listener::{
                conn,
                conn::write::{self, End, error},
                handler::{Application, events, failures},
            },
            wire::Identity,
        },
    },
};
use dope_test::harness::signals::LocalGate;
use o3::buffer::{
    Residency, View,
    bytes::TryRetain,
    hold,
    resident::bound,
    storage::{self, provided::account, range},
};
use o3::mem::Rejected;
use sark_core::http::h1::switch::Kind;
use sark_h1::switch::{self, Engine};
use sark_ws::server::{self, app::Sink};

const SWITCH_LEN: usize = 1024 * 1024;
pub static SWITCH_BYTES: [u8; SWITCH_LEN] = [b'S'; SWITCH_LEN];

#[derive(Default)]
pub struct Facts {
    pub sent: LocalGate,
    pub moved: LocalGate,
    pub closed: LocalGate,
    pub raw: Cell<Vec<u8>>,
    pub owner: Cell<Option<u8>>,
    pub raw_owner: Cell<Option<u8>>,
    pub error: Cell<Option<Error>>,
}

pub enum Error {
    Output(error::Admission),
    Stage(switch::Error<Staged>),
    Publish(egress::Failure),
    Retain(storage::AllocError),
    Project(range::Error),
    Attach(switch::Mode<Kind, Infallible>),
}

pub struct Staged {
    owner: u8,
    tail: Option<storage::Shared>,
}

type Native<'a, 'w, 'd, ID> = conn::Ctx<
    'a,
    'w,
    'd,
    conn::Bundle<'d, ID, Identity, Content<'d>, (), exec::Guaranteed<bound::Unbounded>>,
>;

impl Facts {
    fn absorb_raw(&self, bytes: &[u8]) {
        if !bytes.is_empty() {
            let mut raw = self.raw.take();
            raw.extend_from_slice(bytes);
            self.raw.set(raw);
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for &Facts {
    type Conn = switch::Enabled<Staged>;
    type Build = Infallible;
    type Wire = Identity;
    type Native = native::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Content<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::Unbounded>;
    type Input = receive::Delivery<receive::Borrowed, true, true>;
    type Peer = ();
    const NOTIFY: bool = true;

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(switch::Enabled::default())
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
        if let Ok(raw) = state.raw() {
            if let Some(first) = self.raw_owner.replace(Some(raw.owner)) {
                assert_eq!(raw.owner, first);
            }
            self.absorb_raw(chunk.as_ref());
            native.close_after(Stated::Handler);
            return receive::Outcome::Continue;
        }
        match self.stage(state, &mut native, chunk, driver) {
            Ok(()) => receive::Outcome::Continue,
            Err(cause) => {
                self.error.set(self.error.take().or(Some(cause)));
                receive::Outcome::CloseAfter
            }
        }
    }
}

impl Facts {
    fn stage<'w, 'd: 'w, ID: route::Identity, R: TryRetain>(
        &self,
        state: &mut switch::Enabled<Staged>,
        native: &mut Native<'_, 'w, 'd, ID>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Error> {
        assert_eq!(chunk.as_ref().first(), Some(&b'R'));
        let length = chunk.as_ref().len();
        let mut output = MaybeUninit::uninit();
        let output =
            write::Turn::try_admit::<false>(native, driver, &mut output).map_err(Error::Output)?;
        state
            .try_stage(switch::Transition::new(
                Kind::Connect,
                Staged {
                    owner: 7,
                    tail: None,
                },
            ))
            .map_err(Error::Stage)?;
        let output = write::Turn::stage(output, SWITCH_BYTES.as_slice());
        write::Staged::try_publish(output, (), End::Open).map_err(Error::Publish)?;
        let retained = chunk.try_retain().map_err(Error::Retain)?;
        let tail = retained
            .project(1..length)
            .map_err(Rejected::discard)
            .map_err(Error::Project)?;
        let staged = state.staged_mut().map_err(Error::Attach)?;
        assert!(staged.tail.replace(tail).is_none());
        self.sent.handle().hit();
        Ok(())
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for &Facts {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut switch::Enabled<Staged>,
        native: Native<'_, 'w, 'd, ID>,
        _: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Sent = reason {
            let Ok(_drained) = native.try_drain() else {
                return;
            };
            if let Some(staged) = state.commit() {
                if let Some(tail) = staged.tail.take() {
                    self.absorb_raw(tail.as_ref());
                }
                self.owner.set(Some(staged.owner));
                assert_eq!(state.mode(), switch::Mode::Raw(Kind::Connect));
                self.moved.handle().hit();
            }
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for &Facts {
    fn closing(
        self: Pin<&mut Self>,
        _: &mut switch::Enabled<Staged>,
        end: events::End<'_, 'd, ID>,
    ) {
        if let events::End::Closing { .. } = end {
            self.closed.handle().hit();
        }
    }
}

pub struct RejectCopy;

pub const COPY_ERROR: hold::Error =
    hold::Error::Account(account::Cause::Exhausted { count: 1, limit: 0 });

impl AsRef<[u8]> for RejectCopy {
    fn as_ref(&self) -> &[u8] {
        b"x"
    }
}

impl Residency for RejectCopy {
    fn resident(&self) -> usize {
        0
    }
}

impl hold::raw::Slice for RejectCopy {
    fn try_admit(view: View<'_, Self>) -> Result<(), hold::Error> {
        assert!(view.is_empty());
        Err(COPY_ERROR)
    }
}

impl Sink for RejectCopy {
    type Capacity = usize;

    fn message(
        &self,
        _: server::Message<'_>,
        _: server::Response<'_>,
    ) -> Result<ControlFlow<()>, server::Error> {
        unreachable!("message")
    }

    fn failed(&self, _: server::Error) {
        unreachable!("failure")
    }
}
