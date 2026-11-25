use core::ops::ControlFlow;

use crate::{
    body::{Segmented, admit::{Finished, Open, Track}},
    decode::{
        exec, request,
        state::{
            Admission, Admitted, Flow, Fold, Map, Routed, Set, Uniforms, Whole, admit, body,
            open,
        },
    },
};

/// One-route representation with no route discriminant.
pub struct Uniform<P, F: Set> {
    slot: Whole<P>,
    body: request::Body<F::SyncOpen<Segmented>, F::SyncFinished<Segmented>>,
}

impl<P, F: Set> Uniform<P, F> {
    pub const fn new(prep: P, body: request::Body<F::SyncOpen<Segmented>, F::SyncFinished<Segmented>>) -> Self {
        Self {
            slot: Whole::new(prep),
            body,
        }
    }

    pub(super) fn into_parts(self) -> (P, request::Body<F::SyncOpen<Segmented>, F::SyncFinished<Segmented>>) {
        (self.slot.0, self.body)
    }
}

impl<'d, P> Uniform<P, super::Received<'d>> {
    pub fn into_ready(self) -> (P, crate::body::Body<o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>>) {
        match self.body {
            request::Body::Finished(body) => (self.slot.0, body),
            request::Body::Open(never) => match never {},
        }
    }
}

impl<P> Uniform<P, Admitted> {
    pub fn into_request(self) -> AdmittedBody<P> {
        match self.body {
            request::Body::Open(body) => request::Body::Open(request::Admitted::new(self.slot.0, body)),
            request::Body::Finished(body) => request::Body::Finished(request::Admitted::new(self.slot.0, body)),
        }
    }
}

impl<'d, P: request::Prepared<'d, Family = Uniforms<P>>, F: Set> Flow<'d, P, F> for Uniform<P, F> {
    type Family = Uniforms<P>;

    fn map_retain<G: Set, M: Map<'d, P, F, G>>(
        self,
        map: M,
    ) -> ControlFlow<M::Break, (M::Retained, Uniform<P, G>)> {
        let (retained, slot, body) = match self.body {
            request::Body::Open(body) => {
                let (retained, slot, body) = map.sync_open(self.slot, body)?;
                (retained, slot, request::Body::Open(body))
            }
            request::Body::Finished(body) => {
                let (retained, slot, body) = map.sync_done(self.slot, body)?;
                (retained, slot, request::Body::Finished(body))
            }
        };
        ControlFlow::Continue((retained, Uniform { slot, body }))
    }

    fn fold<T: Fold<'d, P, F>>(self, fold: T) -> T::Output {
        match self.body {
            request::Body::Open(body) => fold.sync_open(self.slot, body),
            request::Body::Finished(body) => fold.sync_done(self.slot, body),
        }
    }

    fn finish(self) -> Result<Self, Self>
    where
        F: admit::End,
    {
        let request::Body::Open(body) = self.body else {
            return Err(self);
        };
        Ok(Self {
            slot: self.slot,
            body: request::Body::Finished(F::sync::<Segmented>(body)),
        })
    }

    fn fold_open<V: open::Fold<'d, P, F>>(self, visit: V) -> V::Output
    where
        F: open::Set,
    {
        match self.body {
            request::Body::Open(body) => visit.sync(self.slot, body),
            request::Body::Finished(never) => F::sync_done::<Segmented, _>(never),
        }
    }


}

impl<P, F: Set> body::Flow<F> for Uniform<P, F> {
    fn fold<T: body::Fold<F>>(self, fold: T) -> T::Output {
        match self.body {
            request::Body::Open(body) => fold.apply::<Segmented>(body::Value::SyncOpen(body)),
            request::Body::Finished(body) => fold.apply::<Segmented>(body::Value::SyncFinished(body)),
        }
    }

    fn inspect<V: body::Inspect<F>>(&mut self, visit: V) -> V::Output {
        match &mut self.body {
            request::Body::Open(body) => visit.apply::<Segmented>(body::Mut::SyncOpen(body)),
            request::Body::Finished(body) => visit.apply::<Segmented>(body::Mut::SyncFinished(body)),
        }
    }
}

impl<'d, P: request::Prepared<'d, Family = Uniforms<P>>, G: admit::Payload> Admission<'d, P, G>
    for Uniform<P, Routed>
{
    type Output = Uniform<P, G>;

    fn admit(self) -> Self::Output {
        Uniform {
            slot: self.slot,
            body: match self.body {
                request::Body::Open(body) => request::Body::Open(G::sync_open::<Segmented>(body)),
                request::Body::Finished(body) => request::Body::Finished(G::sync_done::<Segmented>(body)),
            },
        }
    }
}

type AdmittedBody<P> = request::Body<
    request::Admitted<exec::Sync, P, Track<Open>>,
    request::Admitted<exec::Sync, P, Track<Finished>>,
>;
