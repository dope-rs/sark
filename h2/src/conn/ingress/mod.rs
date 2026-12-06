use o3::{
    buffer::{pool, resident, segments::queue, storage},
    mem,
};
use sark_core::life::session;
use sark_http::{
    self,
    field::metadata::{
        block,
        section::{rules, state::Selected},
    },
    payload::compress::dynamic::{mode, plan},
};

use crate::{
    Endpoint,
    conn::{build, event},
};

pub(crate) mod events;
pub(crate) mod header;
pub(crate) mod headers;
pub(crate) mod input;

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrefacePhase {
    Magic,
    InitialSettings,
    Established,
}

pub(super) struct Fields {
    pub(super) plan: pool::Layout,
    pub(super) decoder: plan::Plan<mode::Staged>,
    pub(super) cap: usize,
    pub(super) connect: block::Connect,
}

pub(super) struct Config {
    pub(super) capacity: queue::Capacity,
    pub(super) retention: input::Plan,
    pub(super) headers: Fields,
    pub(super) preface: PrefacePhase,
}

pub(super) struct Ingress<
    'd,
    K: block::Initial,
    P: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> = storage::Shared,
    E: event::Evidence = event::Retirement,
> {
    pub(super) input: input::FrameInput<'d, C>,
    pub(super) event: mem::raw::Storage<event::Event<'d, K, Selected<P>, P::Block, E>>,
    pub(super) headers: headers::Blocks<P, K>,
    /// The decoder stopped at a resumable capacity boundary. Event ownership
    /// may be drained independently before the next decoder turn.
    pub(super) decoder_blocked: bool,
}

impl<
    'd,
    P: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
    K: block::Initial,
> Ingress<'d, K, P, C, E>
{
    pub(super) fn try_new(config: Config) -> Result<Self, build::Ingress> {
        use crate::conn::{
            build::Ingress,
            event::Event,
            ingress::{headers::Blocks, input::FrameInput},
        };
        let Config {
            capacity,
            retention: retain,
            headers,
            preface,
        } = config;
        let event = if preface == PrefacePhase::InitialSettings {
            mem::raw::Storage::filled(Event::PrefaceComplete, ())
        } else {
            mem::raw::Storage::new(())
        };
        Ok(Self {
            input: FrameInput::try_new(capacity, retain, preface).map_err(Ingress::Input)?,
            event,
            headers: Blocks::try_new(headers.plan, headers.decoder, headers.cap, headers.connect)?,
            decoder_blocked: false,
        })
    }
}

impl PrefacePhase {
    pub(super) fn for_role<R: block::Initial>() -> Self {
        match crate::Endpoint::of::<R>() {
            Endpoint::Client => Self::InitialSettings,
            Endpoint::Server => Self::Magic,
        }
    }
}

const _: () = assert!(core::mem::size_of::<PrefacePhase>() == core::mem::size_of::<bool>());
