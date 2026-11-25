use o3::buffer::resident;
use sark_core::{
    body::{Error, Policy, credit, receive::raw::Receive},
    decode::{
        request,
        state::body,
    },
};

use crate::{
    conn::event,
    server::{
        self, payload,
        payload::Buffer,
        state::exchange::{Data, Input, Accepted, Receiving, Rejected},
    },
};

/// An exact carrier's routed request and the exclusive account it charges.
pub(crate) struct Route<'a, 'c, F, O>
where
    O: credit::Origin,
{
    route: &'a mut request::Guarded<F>,
    ledger: &'a mut credit::raw::Ledger<'c, O>,
}

impl<'a, 'c, F, O> Route<'a, 'c, F, O>
where
    O: credit::Origin,
{
    /// # Safety
    /// The selected Book must exclusively own this request and this ledger's
    /// account throughout every contained buffer's charged lifetime.
    pub(crate) unsafe fn new(
        route: &'a mut request::Guarded<F>,
        ledger: &'a mut credit::raw::Ledger<'c, O>,
    ) -> Self {
        Self { route, ledger }
    }

    pub(crate) fn try_push<'d, E: credit::Evidence>(
        self,
        evidence: E,
        data: event::DataPayload<resident::Shared<'d>>,
        limits: server::Config,
    ) -> payload::Push<event::DataPayload<resident::Shared<'d>>>
    where F: body::Flow<Accepted<'d>>,
    {
        body::Flow::inspect(self.route.state_mut(), Push { ledger: self.ledger, evidence, data, limits })
    }
}

/// # Safety
/// The selected carrier owns this state and its issuing account.
pub(in crate::server) unsafe fn push_buffered<'d, T, E: credit::Evidence, O: credit::Origin>(
    request: &mut T, ledger: &mut credit::raw::Ledger<'_, O>, evidence: E,
    data: Data<'d>, limits: server::Config,
) -> payload::Push<Data<'d>>
where T: body::Flow<Receiving<'d>>,
{
    body::Flow::inspect(request, Push { ledger, evidence, data, limits })
}

struct Push<'a, 'c, 'd, E, O: credit::Origin> {
    ledger: &'a mut credit::raw::Ledger<'c, O>,
    evidence: E,
    data: Data<'d>,
    limits: server::Config,
}

impl<'d, E: credit::Evidence, O: credit::Origin> Push<'_, '_, 'd, E, O> {
    fn sync<P: Policy>(self, body: &mut P::Receiving<'d, Data<'d>>) -> payload::Push<Data<'d>> {
        let request = self.limits.request(<P::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::max_body(body));
        // SAFETY: the entry and ledger are borrowed from their original carrier.
        payload::classify(unsafe { Receive::try_push(body, self.ledger, self.evidence, self.data, request, self.limits.connection()) })
    }

    fn buffered(self, body: &mut Buffer<'d>) -> payload::Push<Data<'d>> {
        // SAFETY: the entry and ledger are borrowed from their original carrier.
        let mut body = unsafe { payload::raw::Loan::new(body, self.ledger) };
        let request = self.limits.request(body.max_body());
        body.try_push(self.ledger, self.evidence, self.data, request, self.limits.connection())
    }
}

impl<'d, E: credit::Evidence, O: credit::Origin> body::Inspect<Accepted<'d>> for Push<'_, '_, 'd, E, O> {
    type Output = payload::Push<Data<'d>>;
    fn apply<P: Policy>(self, value: body::Mut<'_, Accepted<'d>, P>) -> Self::Output {
        match value {
            body::Mut::SyncOpen(buffer) => self.sync::<P>(buffer),
            body::Mut::TaskOpen(buffer) | body::Mut::UnsupportedOpen(buffer) => self.buffered(buffer),
            body::Mut::DuplexOpen(chain) => {
                drop(self.evidence);
                match self.data.try_append(chain) {
                    Ok(()) => payload::Push::Accepted,
                    Err(failure) => { let (input, error) = failure.into_parts(); payload::Push::Rejected { input, error: payload::Error::Segments(error) } }
                }
            }
            body::Mut::SyncFinished(_) | body::Mut::TaskFinished(_) | body::Mut::UnsupportedFinished(_) | body::Mut::DuplexFinished(_) => {
                drop(self.evidence);
                payload::Push::Rejected { input: self.data, error: payload::Error::Body(Error::InputFinished) }
            }
        }
    }
}

impl<'d, E: credit::Evidence, O: credit::Origin> body::Inspect<Receiving<'d>> for Push<'_, '_, 'd, E, O> {
    type Output = payload::Push<Data<'d>>;
    fn apply<P: Policy>(self, value: body::Mut<'_, Receiving<'d>, P>) -> Self::Output {
        match value {
            body::Mut::SyncOpen(buffer) => self.sync::<P>(buffer),
            body::Mut::TaskOpen(buffer) => self.buffered(buffer),
            body::Mut::SyncFinished(never) | body::Mut::TaskFinished(never)
            | body::Mut::DuplexOpen(never) | body::Mut::DuplexFinished(never)
            | body::Mut::UnsupportedOpen(never) | body::Mut::UnsupportedFinished(never) => match *never {},
        }
    }
}

/// One selected request kept with its original account until its body is closed.
pub(crate) struct Closing<'a, 'c, T, O: credit::Origin> {
    request: T,
    ledger: &'a mut credit::raw::Ledger<'c, O>,
}

impl<'a, 'c, T, O: credit::Origin> Closing<'a, 'c, T, O> {
    /// # Safety
    /// The exclusive carrier must have retained this request and this account
    /// together throughout the contained body's charged lifetime.
    pub(crate) unsafe fn new(request: T, ledger: &'a mut credit::raw::Ledger<'c, O>) -> Self {
        Self { request, ledger }
    }

    pub(crate) fn discard<'d, F, E>(self, evidence: E) -> Result<(), payload::Error>
    where
        F: Input<'d>,
        T: body::Flow<F>,
        E: credit::Evidence,
    {
        body::Flow::fold(
            self.request,
            Close {
                ledger: self.ledger,
                evidence,
            },
        )
    }
}

/// A routed request consumed under its selected Book's original account.
pub(crate) struct Routed<'a, 'c, F, O>
where
    O: credit::Origin,
{
    route: request::Guarded<F>,
    ledger: &'a mut credit::raw::Ledger<'c, O>,
}

impl<'a, 'c, F, O> Routed<'a, 'c, F, O>
where
    O: credit::Origin,
{
    /// # Safety
    /// The selected Book must have exclusively retained this request and this
    /// ledger's account throughout every contained buffer's charged lifetime.
    pub(crate) unsafe fn new(
        route: request::Guarded<F>,
        ledger: &'a mut credit::raw::Ledger<'c, O>,
    ) -> Self {
        Self { route, ledger }
    }

    pub(crate) fn discard<'d, E: credit::Evidence>(self, evidence: E) -> Result<(), payload::Error>
    where F: body::Flow<Accepted<'d>>,
    {
        let request = self.route.into_state();
        Closing { request, ledger: self.ledger }.discard::<Accepted<'d>, _>(evidence)
    }
}

struct Close<'a, 'c, E, O: credit::Origin> {
    ledger: &'a mut credit::raw::Ledger<'c, O>,
    evidence: E,
}

impl<'d, F, E, O> body::Fold<F> for Close<'_, '_, E, O>
where
    F: Input<'d>,
    E: credit::Evidence,
    O: credit::Origin,
{
    type Output = Result<(), payload::Error>;

    fn apply<P: Policy>(self, value: body::Value<F, P>) -> Self::Output {
        let Self { ledger, evidence } = self;
        let release = match value {
            body::Value::SyncOpen(body) => <P::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::into_release(F::sync_open::<P>(body)),
            body::Value::SyncFinished(body) => <P::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::into_release(F::sync_done::<P>(body)),
            body::Value::TaskOpen(body) => { let body: Buffer<'d> = body.into(); body.inner.into_release() },
            body::Value::TaskFinished(body) => { let body: Buffer<'d> = body.into(); body.inner.into_release() },
            body::Value::UnsupportedOpen(body) => { let body: Buffer<'d> = body.into(); body.inner.into_release() },
            body::Value::UnsupportedFinished(body) => { let body: Buffer<'d> = body.into(); body.inner.into_release() },
            body::Value::DuplexOpen(body) | body::Value::DuplexFinished(body) => { drop(body); return Ok(()); }
        };
        // SAFETY: Closing's selected-carrier invariant covers this release.
        let release = unsafe { ledger.bind(release) };
        payload::discard(release, ledger, evidence)
    }

}

// SAFETY: the rejection keeps exactly one unchanged Buffer or an uncharged duplex
// marker. Delegating the body binding preserves storage and every obligation.
unsafe impl<O: credit::Origin> credit::raw::Bind for Rejected<O> {
    type Origin = O;
    type Bound<Q: credit::Origin> = Rejected<Q>;

    unsafe fn bind<Q: credit::Origin>(self, origin: Q) -> Self::Bound<Q> {
        match self {
            Self::Body(body) => {
                // SAFETY: the selected carrier establishes this body's account.
                Rejected::Body(unsafe { credit::raw::Bind::bind(body, origin) })
            }
            Self::Duplex => Rejected::Duplex,
        }
    }
}
