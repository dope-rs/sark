use crate::body::{
    self, Intake, admit,
    credit::{self, Balance, Parts},
    flow::{self, PushError},
};
use core::{convert::Infallible, num::NonZero, ops::Deref, task::Poll};
use o3::{
    buffer::{resident, segments, storage},
    mem::{self, Rejected, slot},
};
use sark_http::request::Id;
use sark_json::segment;

type Seed<T, O, E> = Result<T, (credit::Release<O>, E)>;

#[repr(C)]
pub struct Receiver<
    'd,
    C: flow::Codec<'d>,
    I: Copy = (),
    R: Copy = (),
    P: admit::Phase = admit::Open,
    A = <<C as flow::Codec<'d>>::Buffer as flow::Buffer<'d>>::Credit,
    B: admit::Extent = usize,
> {
    pub(in crate::body) source: P::Storage<'d, C, I, R>,
    pub scan: <C::Buffer as flow::Buffer<'d>>::Scan,
    pub(in crate::body) length: P::Track<B>,
    pub(in crate::body) account: A,
}

impl<'d, C: flow::Codec<'d>, I: Copy, R: Copy, P: admit::Phase, A, B: admit::Extent> Deref
    for Receiver<'d, C, I, R, P, A, B>
{
    type Target = P::Track<B>;

    fn deref(&self) -> &Self::Target {
        &self.length
    }
}

impl<
    'd,
    C: flow::Codec<'d>,
    I: Copy,
    R: Copy,
    P: admit::Phase,
    A: credit::Balance,
    B: admit::Extent,
> body::Release for Receiver<'d, C, I, R, P, A, B>
{
    fn amount(&self) -> credit::Amount {
        self.account.into()
    }
}

impl<'d, C: flow::Buffer<'d>, I: Copy, R: Copy, A: Default> From<admit::Empty>
    for Receiver<'d, C, I, R, admit::Buffered, A>
{
    fn from(_: admit::Empty) -> Self {
        Self {
            source: Default::default(),
            length: body::Len(0),
            scan: C::Scan::default(),
            account: A::default(),
        }
    }
}

impl<'d, C: flow::Buffer<'d>, I: Copy, R: Copy, P, B: admit::Extent>
    Receiver<'d, C, I, R, P, C::Parts, B>
where
    P: admit::Phase<Storage<'d, C, I, R> = C::Storage<I, R>>,
{
    pub fn retained(&self) -> credit::Amount {
        C::retained::<I, R>(&self.source, *self.length.as_ref(), &self.account)
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Buffer<'d>, A: Default, B: admit::Extent>
    From<(C::Scan, admit::Track<admit::Open, B>)> for Receiver<'d, C, I, R, admit::Open, A, B>
{
    fn from((scan, length): (C::Scan, admit::Track<admit::Open, B>)) -> Self {
        Self {
            source: Default::default(),
            scan,
            length,
            account: A::default(),
        }
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Buffer<'d>, A: Default, B: admit::Extent>
    From<admit::Track<admit::Open, B>> for Receiver<'d, C, I, R, admit::Open, A, B>
{
    fn from(length: admit::Track<admit::Open, B>) -> Self {
        Self::from((C::Scan::default(), length))
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Buffer<'d>, A: Default, B: admit::Extent>
    Receiver<'d, C, I, R, admit::Open, A, B>
{
    pub fn start<'a, G>(
        output: slot::Vacant<'a, Self, G>,
        scan: C::Scan,
        track: admit::Track<admit::Open, B>,
    ) -> slot::Occupied<'a, Self, G> {
        output.insert(Self::from((scan, track)))
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Codec<'d>, A: Default, B: admit::Extent>
    Receiver<'d, C, I, R, admit::Open, A, B>
{
    pub fn open(context: Id<'d>, track: admit::Track<admit::Open, B>) -> Self {
        C::open_scan(context, Default::default(), track)
    }
}

impl<'d, C: flow::Buffer<'d>, I: Copy, R: Copy, P: admit::Phase, A: Parts, B: admit::Extent>
    Receiver<'d, C, I, R, P, A, B>
{
    pub fn complete<O>(owner: O) -> flow::Transition<C::Completed<I, R, O>, O, C::Error>
    where
        O: Deref<Target = Self> + flow::Field<Storage = C::Storage<I, R>>,
    {
        let len = *owner.length.as_ref();
        let scan = owner.scan;
        let parts = *owner.account.parts();
        C::complete::<I, R, _>(owner, scan, &parts, len)
    }
}

impl<'d, C: flow::Codec<'d>, A, B: admit::Extent> Receiver<'d, C, (), (), admit::Open, A, B> {
    pub fn try_exact(&mut self, len: usize) -> Result<(), body::Error> {
        self.length.try_exact(len)
    }
}

impl<'d, C: flow::Buffer<'d>, B: admit::Extent> Receiver<'d, C, (), (), admit::Open, C::Parts, B> {
    pub fn buffer<'a>(
        mut owner: slot::Occupied<'a, Self>,
        exact: usize,
    ) -> flow::Transition<flow::Flushed<'a, Self>, slot::Occupied<'a, Self>> {
        if let Err(error) = owner.get_mut().try_exact(exact) {
            return Err(Rejected::new(owner, error));
        }
        if let Err(error) = owner.length.try_check() {
            return Err(Rejected::new(owner, error));
        }
        Ok(flow::Flushed(owner))
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Codec<'d>>
    Receiver<'d, C, I, R, admit::Finished, <C::Buffer as flow::Buffer<'d>>::Parts>
{
    pub fn poll(&mut self, budget: NonZero<usize>) -> Poll<Result<C::Part, C::Error>> {
        C::poll_closed::<I, R>(&mut self.source, budget, self.account.parts())
    }
}

impl<'d, I: Copy + mem::raw::Convert<()>, C, A: Balance, B: admit::Extent>
    Receiver<'d, C, I, Infallible, admit::Open, A, B>
where
    C: flow::Codec<'d, Buffer: flow::Buffer<'d, Credit = A>>,
{
    pub fn join<O: credit::Origin, E: credit::Evidence>(
        loan: &mut credit::Loan<&mut Self, O>,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
        source: flow::Segments<'d, I, Infallible>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<usize, PushError<flow::Segments<'d, I, Infallible>, C::JoinError>> {
        let Self {
            length: track,
            account: credit,
            scan,
            source: codec,
        } = loan.value;
        let incoming = source.as_ref();
        let len = incoming.map_or(0, |source| source.len().get());
        let next = track.try_advance(len).map_err(PushError::Body)?;
        let amount = match (<C::Buffer as flow::Buffer<'d>>::INTAKE, incoming) {
            (Intake::Retain, Some(source)) => {
                credit::Amount::new(len, segments::Count::new(source.count().get()))
            }
            _ => credit::Amount::default(),
        };
        let change = credit
            .reserve(ledger.amount(), amount, rmax, cmax)
            .map_err(body::Error::Credit)
            .map_err(PushError::Body)?;
        C::join(codec, scan, source, root).map_err(PushError::Codec)?;
        Into::<credit::Amount>::into(change).reserved(event);
        next.commit();
        Ok(len)
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Codec<'d>, A> From<slot::Occupied<'_, Self>>
    for Receiver<'d, C, I, R, admit::Finished, A>
{
    fn from(owner: slot::Occupied<'_, Self>) -> Self {
        owner.take().0
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Buffer<'d>, A: Copy, B: admit::Extent>
    Receiver<'d, C, I, R, admit::Open, A, B>
{
    pub fn try_buffered(self) -> flow::Transition<Receiver<'d, C, I, R, admit::Buffered, A>, Self> {
        if let Err(error) = self.length.try_check() {
            return Err(Rejected::new(self, error));
        }
        Ok(Receiver {
            source: self.source,
            scan: self.scan,
            length: body::Len(self.length.len()),
            account: self.account,
        })
    }
}

impl<'d, C: flow::Codec<'d>, I: Copy, R: Copy, P: admit::Phase> Receiver<'d, C, I, R, P> {
    pub fn seed<S, O: credit::Origin>(
        loan: credit::Loan<Receiver<'d, C::Buffer, I, R, S>, O>,
        context: Id<'d>,
    ) -> Seed<credit::Loan<Self, O>, O, C::SeedError>
    where
        S: admit::Phase<
                Track<usize> = P::Track<usize>,
                Storage<'d, C::Buffer, I, R> = <C::Buffer as flow::Buffer<'d>>::Storage<I, R>,
            >,
        P::Storage<'d, C, I, R>: From<C::Open<I, R>>,
    {
        let credit::Loan { value, origin } = loan;
        let Receiver {
            source,
            scan,
            length,
            account,
        } = value;
        let source = match C::seed::<I, R>(context, source) {
            Ok(source) => source.into(),
            Err(error) => return Err((credit::Release::new(account.into(), origin), error)),
        };
        Ok(credit::Loan {
            value: Self {
                source,
                scan,
                length,
                account,
            },
            origin,
        })
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Codec<'d>, A: Copy, B: admit::Extent>
    TryFrom<Receiver<'d, C, I, R, admit::Open, A, B>>
    for Receiver<'d, C, I, R, admit::Finished, A>
{
    type Error = Rejected<Receiver<'d, C, I, R, admit::Open, A, B>, body::Error>;

    fn try_from(open: Receiver<'d, C, I, R, admit::Open, A, B>) -> Result<Self, Self::Error> {
        if let Err(error) = open.length.try_check() {
            return Err(Rejected::new(open, error));
        }
        Ok(Self {
            source: open.source.into(),
            scan: open.scan,
            length: body::Len(open.length.len()),
            account: open.account,
        })
    }
}

impl<'d, T: segment::Decode<Id<'d>>, I: Copy, R: Copy, P: admit::Phase, B: admit::Extent>
    Receiver<'d, segment::Decoder<'d, T, Id<'d>>, I, R, P, credit::Amount, B>
{
    pub(super) fn release<F: Copy, W: Copy, O: credit::Domain, E: credit::Evidence>(
        &mut self,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
    ) where
        P: admit::Phase<
                Storage<'d, segment::Decoder<'d, T, Id<'d>>, I, R> = segment::Decoder<
                    'd,
                    T,
                    Id<'d>,
                    F,
                    W,
                >,
            >,
    {
        let amount = credit::Amount::new(self.source.take_bytes(), self.source.take_chunks());
        Balance::retire(&mut self.account, ledger.amount(), amount)
            .released(event, credit::Disposition::Discarded);
    }
}
