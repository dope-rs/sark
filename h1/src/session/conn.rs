use crate::wire::{body::chunked, head, recv};

pub struct Conn<'d, R, A, S, T> {
    pub recv: recv::Buffer,
    pub chunked: chunked::Chunked,
    pub request: R,
    pub discard_remaining: usize,
    pub active: A,
    pub session: S,
    pub deferred_action: Option<sark_http::payload::fixed::Body<'d>>,
    pub deferred: head::Connection,
    pub transitions: T,
}

impl<'d, R: super::Request, A: super::Activity, S, T> Conn<'d, R, A, S, T> {
    pub fn can_resume(&self) -> bool {
        self.request.has_work()
            || (self.deferred == head::Connection::KeepAlive && !self.recv.is_empty())
    }

    pub fn has_work(&self) -> bool {
        self.can_resume() || self.deferred_action.is_some() || self.active.is_active()
    }
}

impl<'d, R: super::Request, A: super::Activity, S, T: crate::switch::Engine>
    Conn<'d, R, A, S, T>
{
    pub fn can_receive(&self) -> bool {
        matches!(self.transitions.mode(), crate::switch::Mode::Http)
            && matches!(self.deferred, head::Connection::Close)
            && !self.active.is_active() && self.deferred_action.is_none()
    }
}

impl<'d, R: super::Request, A: super::Activity, S>
    Conn<'d, R, A, S, crate::switch::Disabled>
{
    pub fn close_gate(&self) -> dope::manifold::network::connection::slot::types::CloseGate {
        use dope::manifold::network::connection::slot::types::CloseGate;
        if self.discard_remaining != 0 || self.has_work() {
            CloseGate::Deferred
        } else { CloseGate::Immediate }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Admitted,
    Closed,
}
