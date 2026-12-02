use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, pin::Pin};

use dope::{
    core::{
        driver::{self, route},
        random,
    },
    manifold::{
        app::receive,
        network::{
            connection::egress::exec,
            listener::{
                conn,
                handler::{Application, PostDrain, failures},
            },
            wire::Identity,
        },
    },
};
use dope_test::harness::signals::Gate;
use o3::buffer::{bytes::TryRetain, resident::bound, storage};
use sark_core::manifold::Content;
use sark_h1::switch;
use sark_http::{h1::switch::Kind, payload::fixed};

const SWITCH_LEN: usize = 1024 * 1024;
pub static SWITCH_BYTES: [u8; SWITCH_LEN] = [b'S'; SWITCH_LEN];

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
    pub raw: &'a Cell<Vec<u8>>,
    pub owner: &'a Cell<Option<u8>>,
}

impl App<'_> {
    fn absorb_raw(&self, bytes: &[u8]) {
        if !bytes.is_empty() {
            let mut raw = self.raw.take();
            raw.extend_from_slice(bytes);
            self.raw.set(raw);
        }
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
    const DRAIN_NOTIFY: bool = true;

    fn connection(self: Pin<&Self>, _: &random::Seed) -> Result<Self::Conn, Self::Build> {
        Ok(switch::Enabled::default())
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
    ) -> bool {
        matches!(state.mode(), switch::Mode::Switching(_))
    }

    fn close(self: Pin<&mut Self>, _: &mut Self::Conn, _: conn::Id<'d, ID>) {
        self.get_mut().closed.hit();
    }

    fn send_drained(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        _: conn::Drained<'_, 'w, 'd, ID, Identity>,
    ) -> PostDrain {
        let this = self.get_mut();
        if let Some(staged) = state.commit() {
            if let Some(tail) = staged.tail.take() {
                this.absorb_raw(tail.as_slice());
            }
            this.owner.set(Some(staged.owner));
            assert_eq!(state.mode(), switch::Mode::Raw(Kind::Connect));
            this.moved.hit();
        }
        PostDrain::Idle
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
        if let Ok(raw) = state.raw() {
            assert_eq!(raw.owner, 7);
            this.absorb_raw(chunk.as_ref());
            native.close_after();
            return receive::Outcome::Continue;
        }
        assert_eq!(chunk.as_ref().first(), Some(&b'R'));
        let length = chunk.as_ref().len();
        let mut output = MaybeUninit::uninit();
        let output = native
            .try_output(driver, &mut output)
            .expect("native output");
        state
            .try_stage(switch::Transition::new(
                Kind::Connect,
                Staged {
                    owner: 7,
                    tail: None,
                },
            ))
            .ok()
            .expect("HTTP transition");
        let output = conn::write::Output::stage(output, fixed::Body::new(&SWITCH_BYTES));
        assert!(
            conn::write::Output::try_publish(output, (), conn::write::End::Open).is_ok(),
            "native publication"
        );
        let tail = chunk
            .try_retain()
            .expect("retain tail")
            .project(1..length)
            .map_err(o3::mem::Rejected::discard)
            .expect("restrict tail");
        let staged = state.staged_mut().expect("switching before drain");
        assert!(
            staged.tail.replace(tail).is_none(),
            "one affine switch tail"
        );
        this.sent.hit();
        receive::Outcome::Continue
    }
}
