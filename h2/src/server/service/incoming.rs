use crate::{
    conn::event,
    frame::numbers,
    server::{
        Buffered, Selected, response,
        response::opening::Opening,
        service::{Connection, Fields},
        task::{Phase, run},
    },
};
use sark_core::http::{field::metadata::section::rules, payload::response::status::Code};
use sark_core::{
    body::{self, admit, credit},
    life::{self, exchange, mode},
    manifold::{schedule::LANES, task::response::State},
};

type Loan<'d, O> = credit::Loan<Buffered<'d, Fields, body::Segmented>, O>;
type Ready<'d> = Buffered<'d, Fields, body::Segmented, admit::Buffered>;

pub enum Incoming<'d, O: credit::Origin> {
    Open { loan: Loan<'d, O> },
    Ready { request: Ready<'d> },
    Status { code: Code },
    Head { head: response::Head<'d> },
    Body(response::Pending<'d>),
}

impl<'d, O: credit::Origin> Opening<0, Loan<'d, O>> for Incoming<'d, O> {
    fn from_open(value: Loan<'d, O>) -> Self {
        Self::Open { loan: value }
    }

    fn open_mut(&mut self) -> &mut Loan<'d, O> {
        let Self::Open { loan: body } = self else {
            unreachable!("open")
        };
        body
    }

    fn into_open(self) -> Loan<'d, O> {
        let Self::Open { loan: body } = self else {
            unreachable!("open")
        };
        body
    }
}

impl<'d, O: credit::Origin> Phase<0, Ready<'d>> for Incoming<'d, O> {
    fn from_end(value: Ready<'d>) -> Self {
        Self::Ready { request: value }
    }
}

impl<'d, O: credit::Origin> run::Incoming<'d> for Incoming<'d, O> {
    type BodyState = ();

    fn status(code: Code) -> Self {
        Self::Status { code }
    }

    fn head(head: response::Head<'d>) -> Self {
        Self::Head { head }
    }

    fn head_mut(&mut self) -> &mut response::Head<'d> {
        let Self::Head { head } = self else {
            unreachable!("head")
        };
        head
    }

    fn body(pending: response::Pending<'d>, _: State) -> Self {
        Self::Body(pending)
    }

    fn body_mut(&mut self) -> (&mut response::Pending<'d>, &()) {
        let Self::Body(pending) = self else {
            unreachable!("body")
        };
        (pending, &())
    }

    fn state(_: &()) -> State {
        State::Complete(life::Outcome::Completed)
    }
}

impl<'d, O: credit::Origin> run::Reset<'d, O> for Incoming<'d, O> {
    fn release(self) -> credit::Release<O> {
        let Self::Open { loan: body } = self else {
            unreachable!("credit")
        };
        body.release()
    }

    fn reset<C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
        input: Self,
        ledger: &mut credit::Ledger<'_, O>,
        conn: &mut Connection<'d, F, E>,
        owner: C,
        key: crate::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) -> Result<(), credit::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, crate::Key>,
    {
        match input {
            Self::Open { loan: body } => body
                .release()
                .try_abandon(ledger, &mut mode.body(exchange::Id::new(owner, key)))?,
            Self::Ready { .. } | Self::Status { .. } => drop(input),
            Self::Head { head } => {
                <Self as run::Incoming<'d>>::release::<_, _, _, LOCAL, CLOSED>(
                    conn.egress(),
                    (head, None),
                    owner,
                    key,
                    mode,
                    code,
                    true,
                );
                return Ok(());
            }
            Self::Body(pending) => {
                pending.settle::<_, _, LOCAL, CLOSED>(conn.egress(), owner, key, mode, code);
                return Ok(());
            }
        }
        response::retire::<_, _, LOCAL, CLOSED>(conn.egress(), owner, key, mode, code);
        Ok(())
    }
}

impl<'d, O: credit::Origin> Incoming<'d, O> {
    pub(super) fn close<F: rules::Policy, E: event::Evidence>(
        selected: Selected<'_, Self, LANES>,
        ledger: &mut credit::Ledger<'_, O>,
        conn: &mut Connection<'d, F, E>,
        pending: Option<numbers::ErrorCode>,
    ) {
        let key = selected.key();
        let result = <Self as run::Reset<'d, O>>::reset::<_, _, _, _, false, false>(
            selected.remove(),
            ledger,
            conn,
            (),
            key,
            &mut mode::Disabled(()),
            numbers::ErrorCode::NoError,
        );
        let code = match result {
            Ok(()) => pending,
            Err(error) => Some(numbers::ErrorCode::CODES.credit(&error)),
        };
        if let Some(code) = code {
            conn.egress().cancel(key, code);
        }
    }
}
