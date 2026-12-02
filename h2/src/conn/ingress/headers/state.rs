use core::mem;

use sark_http::field::metadata::{
    hpack::decode,
    section::{rules, storage},
};

use crate::{conn, conn::ingress::headers::Active};

pub(super) enum Mode<P: rules::Policy, K: crate::Role> {
    Idle(decode::Decoder, storage::Scratch),
    Active(Active<P, K>),
    Failed,
}

impl<P: rules::Policy, K: crate::Role> Mode<P, K> {
    pub(super) fn active(&self) -> Option<&Active<P, K>> {
        match self {
            Self::Active(active) => Some(active),
            Self::Idle(_, _) | Self::Failed => None,
        }
    }

    pub(super) fn try_active(&self) -> Result<&Active<P, K>, conn::Error> {
        match self {
            Self::Active(active) => Ok(active),
            Self::Idle(_, _) => Err(conn::Error::HeaderState(conn::HeaderState {
                expected: conn::HeaderPhase::Active,
                actual: conn::HeaderPhase::Idle,
            })),
            Self::Failed => Err(conn::Error::HeaderState(conn::HeaderState {
                expected: conn::HeaderPhase::Active,
                actual: conn::HeaderPhase::Failed,
            })),
        }
    }

    pub(super) fn try_mut(&mut self) -> Result<&mut Active<P, K>, conn::Error> {
        match self {
            Self::Active(active) => Ok(active),
            Self::Idle(_, _) => Err(conn::Error::HeaderState(conn::HeaderState {
                expected: conn::HeaderPhase::Active,
                actual: conn::HeaderPhase::Idle,
            })),
            Self::Failed => Err(conn::Error::HeaderState(conn::HeaderState {
                expected: conn::HeaderPhase::Active,
                actual: conn::HeaderPhase::Failed,
            })),
        }
    }

    pub(super) fn take_idle(&mut self) -> Result<(decode::Decoder, storage::Scratch), conn::Error> {
        match mem::replace(self, Self::Failed) {
            Self::Idle(decoder, scratch) => Ok((decoder, scratch)),
            Self::Active(active) => {
                *self = Self::Active(active);
                Err(conn::Error::HeaderState(conn::HeaderState {
                    expected: conn::HeaderPhase::Idle,
                    actual: conn::HeaderPhase::Active,
                }))
            }
            Self::Failed => Err(conn::Error::HeaderState(conn::HeaderState {
                expected: conn::HeaderPhase::Idle,
                actual: conn::HeaderPhase::Failed,
            })),
        }
    }

    pub(super) fn take_active(&mut self) -> Result<Active<P, K>, conn::Error> {
        match mem::replace(self, Self::Failed) {
            Self::Active(active) => Ok(active),
            Self::Idle(decoder, scratch) => {
                *self = Self::Idle(decoder, scratch);
                Err(conn::Error::HeaderState(conn::HeaderState {
                    expected: conn::HeaderPhase::Active,
                    actual: conn::HeaderPhase::Idle,
                }))
            }
            Self::Failed => Err(conn::Error::HeaderState(conn::HeaderState {
                expected: conn::HeaderPhase::Active,
                actual: conn::HeaderPhase::Failed,
            })),
        }
    }
}
