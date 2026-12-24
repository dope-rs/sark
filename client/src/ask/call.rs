use dope::timer;
use dope_fiber::ask::{self, part};
use sark::reply;
use std::{pin, rc, task};

type Pool<W> = crate::Pool<rc::Rc<crate::Query<W>>, W>;
type Asked<W> = ask::Asked<ask::Ask<Pool<W>, crate::Act, ask::Any>>;

/// one request, asked when it is awaited
#[must_use]
pub struct Call<W: crate::Wire = crate::H1> {
    client: crate::Client<W>,
    query: Result<rc::Rc<crate::Query<W>>, crate::Error>,
    timeout: timer::Span,
    trip: Option<Trip<W>>,
}

struct Trip<W: crate::Wire> {
    asked: Asked<W>,
    first: Option<crate::Miss>,
    end: timer::Due,
}

impl<W: crate::Wire> Trip<W> {
    fn new(client: crate::Client<W>, query: &rc::Rc<crate::Query<W>>, end: timer::Due) -> Self {
        Self {
            asked: go(client, query, end),
            first: None,
            end,
        }
    }

    fn attempts(&self) -> u8 {
        1 + u8::from(self.first.is_some())
    }
}

fn go<W: crate::Wire>(
    client: crate::Client<W>,
    query: &rc::Rc<crate::Query<W>>,
    end: timer::Due,
) -> Asked<W> {
    use crate::Spell as _;
    let act = query.head.verb().into();
    client.0.ask(query.clone(), act).timeout_at(end)
}

impl<W: crate::Wire> Call<W> {
    pub(crate) fn new(client: crate::Client<W>, verb: sark::Verb, path: &str) -> Self {
        let query = crate::Query::new(verb, path);
        Self {
            client,
            query: query
                .map(rc::Rc::new)
                .map_err(|why| crate::Miss::from(why).into()),
            timeout: timer::Span::ms(30_000),
            trip: None,
        }
    }

    pub fn header(mut self, name: &str, value: impl reply::Value) -> Self {
        if let Ok(query) = &mut self.query {
            use crate::Spell as _;
            use sark::head::Known;
            let query = rc::Rc::make_mut(query);
            query.gzip &= !Known::Coding.is_named(name.as_bytes()) || value.is_absent();
            if let Err(why) = query.head.header(name, value) {
                self.query = Err(crate::Miss::from(why).into());
            }
        }
        self
    }

    pub fn body(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        if let Ok(query) = &mut self.query {
            rc::Rc::make_mut(query).body = Some(bytes.into().into());
        }
        self
    }

    pub fn json<M>(mut self, value: &(impl sark::Encode<M> + ?Sized)) -> Self {
        if let Ok(query) = &mut self.query {
            use crate::Spell as _;
            use sark::{json::Writer, reply::Sheet};
            let query = rc::Rc::make_mut(query);
            query.head.json();
            let mut out = Writer::new(Sheet::default());
            value.encode(&mut out);
            let (bytes, result) = out.finish();
            match result {
                Ok(()) => query.body = Some(Vec::from(bytes).into()),
                Err(why) => {
                    self.query = Err(crate::Error {
                        json: Some(why),
                        ..crate::Miss::Unsent(crate::Fault::Json).into()
                    });
                }
            }
        }
        self
    }

    pub fn limit(mut self, limit: u32) -> Self {
        if let Ok(query) = &mut self.query {
            rc::Rc::make_mut(query).limit = limit;
        }
        self
    }

    /// it leaves at most once, also where a second try would do no harm by its verb
    pub fn once(mut self) -> Self {
        if let Ok(query) = &mut self.query {
            rc::Rc::make_mut(query).is_free = false;
        }
        self
    }

    pub fn timeout(self, limit: std::time::Duration) -> Self {
        Self {
            timeout: limit.into(),
            ..self
        }
    }
}

impl<W: crate::Wire> part::Try for Call<W> {
    type Kind = part::Lends;
    type Part = (ask::Seat<Pool<W>>, u8, crate::Client<W>);
    type Good<'l> = crate::Answer<'l>;
    type Owned = crate::Kept;
    type Bad = crate::Error;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<Self::Part, Self::Bad>> {
        let Self {
            client,
            query,
            timeout,
            trip,
        } = self.get_mut();
        let client = *client;
        let query = match query {
            Ok(query) => &*query,
            Err(error) => return task::Poll::Ready(Err(client.error(turn, error.clone()))),
        };
        let trip = trip.get_or_insert_with(|| Trip::new(client, query, turn.after(*timeout)));
        loop {
            use std::task::ready;
            let mut error = match ready!(pin::Pin::new(&mut trip.asked).step(turn)) {
                Ok(seat) => return task::Poll::Ready(Ok((seat, trip.attempts(), client))),
                Err(error) => error,
            };
            use crate::Spell as _;
            let verb = query.head.verb();
            let sent = query.sent.take();
            if sent.is_some() && error.miss == crate::Miss::Unsent(crate::Fault::Late) {
                error.miss = crate::Miss::Open(crate::Fault::Late);
            }
            let is_away = matches!(error.miss, crate::Miss::Unsent(_));
            let is_new = is_away || sent == Some(true) && query.is_free;
            match trip.first {
                None if is_new && error.miss.is_away() && !trip.end.is_past(turn.now()) => {
                    trip.first = Some(error.miss);
                    trip.asked = go(client, query, trip.end);
                    continue;
                }
                Some(first @ crate::Miss::Open(_)) if is_away => error.miss = first,
                _ => {}
            }
            error.attempts = trip.attempts();
            error.verb = Some(verb);
            error.is_free = query.is_free;
            return task::Poll::Ready(Err(client.error(turn, error)));
        }
    }

    fn lend<'l>(
        (seat, attempts, client): Self::Part,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> Result<Self::Good<'l>, Self::Bad> {
        let answer = ask::Ask::<_, crate::Act, ask::Any>::lend(seat, turn, loan)?;
        let origin = if answer.status.is_error() {
            client.origin(turn)
        } else {
            None
        };
        Ok(crate::Answer {
            attempts,
            origin,
            ..answer
        })
    }

    fn to_owned(answer: Self::Good<'_>) -> Result<Self::Owned, Self::Bad> {
        Ok(answer.into())
    }

    fn late(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> dope_fiber::time::Late<Self::Bad> {
        if self.is_kept()
            && let Ok(query) = &self.query
            && query.sent.get().is_some()
        {
            use crate::Spell as _;
            let error = crate::Error {
                verb: Some(query.head.verb()),
                ..crate::Miss::Open(crate::Fault::Late).into()
            };
            return dope_fiber::time::Late::Told(self.client.error(turn, error));
        }
        dope_fiber::time::Late::Unsent
    }

    fn is_kept(&self) -> bool {
        let query = self.query.as_ref();
        query.is_ok_and(|query| !query.is_free)
    }
}

impl<W: crate::Wire> dope_fiber::Await for Call<W> {
    type Output<'l> = Result<crate::Answer<'l>, crate::Error>;

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        <Self as part::Try>::look(self, turn, loan)
    }
}
