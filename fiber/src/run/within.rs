use crate::{host, run};
use dope::{queue, timer, wake};
use dope_manifold::worker;
use dope_sys::ring;
use std::marker;

pub(super) struct Within<K, S>(K, marker::PhantomData<S>);

impl<K, S> Within<K, S> {
    pub(super) const fn new(kinds: K) -> Self {
        Self(kinds, marker::PhantomData)
    }
}

impl<K: worker::Wide, S> worker::Wide for Within<K, S> {
    type Own = K::Own;
    const LAND: u32 = K::LAND;
    const WHOLE: bool = K::WHOLE;
    const WIDTH: u8 = K::WIDTH;
    const BELLS: wake::Size = K::BELLS;
    const NEED: u32 = K::NEED;
    const MORE: u32 = K::MORE;
}

impl<'d, N, K, S> worker::Kinds<'d, N> for Within<K, S>
where
    N: worker::Nat,
    K: worker::Kinds<'d, N, Host = host::Base<'d, S>>,
    S: run::Server,
{
    type Host = sark::Host<crate::Host<'d, S>>;

    fn land<R: ring::raw::Kernel>(
        &mut self,
        batch: &mut queue::Batch<'_, 'd, queue::Three, R>,
        now: timer::Tick,
        host: &mut Self::Host,
        bell: &'d wake::Bell,
    ) -> worker::Run {
        self.0.land(batch, now, &mut host.app.base, bell)
    }

    fn wake<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut Self::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        self.0.wake(now, &mut host.app.base, ring, bell);
    }

    fn sweep<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut Self::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        self.0.sweep(now, &mut host.app.base, ring, bell);
    }

    fn call<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut Self::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        self.0.call(now, &mut host.app.base, ring, bell);
    }

    fn admit<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut Self::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        self.0.admit(now, &mut host.app.base, ring, bell);
    }

    fn rest(&mut self, now: timer::Tick, host: &mut Self::Host) -> timer::Due {
        self.0.rest(now, &mut host.app.base)
    }

    fn tell(&mut self, bell: &'d wake::Bell) {
        self.0.tell(bell);
    }

    fn handed(&mut self, handed: &queue::Handed<'_, 'd>) {
        self.0.handed(handed);
    }
}
