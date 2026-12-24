use crate::{head, pack::rows, press, reply};
use dope_manifold::{desk, keep, worker};

pub struct Host<H> {
    pub app: H,
    pub ink: reply::Ink,
    pub slate: Option<Box<rows::Slate>>,
    pub spare: crate::Spare<head::Kept>,
    pub links: crate::Spare<crate::Link>,
}

impl<H> Host<H> {
    /// `room`: how much memory the places of bodies may keep for the next, bought before the doors open
    pub fn new(app: H, press: press::Press, clock: crate::Clock, room: usize) -> Self {
        Self {
            app,
            ink: reply::Ink { press, clock },
            slate: None,
            spare: crate::Spare::new(room),
            links: crate::Spare::new(0),
        }
    }
}

impl<H: worker::Host> worker::Host for Host<H> {
    type Log = H::Log;
}

impl<'d, U: desk::Pool, I, H: desk::Lend<'d, U, I>> desk::Lend<'d, U, I> for Host<H> {
    fn desk(&mut self) -> &mut desk::Desk<'d, U> {
        self.app.desk()
    }
}

impl<S, H: keep::Lent<S>> keep::Lent<S> for Host<H> {
    fn stock(&mut self) -> &mut keep::Stock<S> {
        self.app.stock()
    }
}
