use crate::body::{
    admit,
    credit::{Ledger, Loan, Stored},
    flow,
};
use core::marker::PhantomData;
use o3::{base::marker::ThreadBound, mem::slot};
use sark_http::request::Id;

pub struct Single {
    _thread: ThreadBound,
}

type Active<'d, C, P, B> = flow::Receiver<
    'd,
    C,
    (),
    (),
    P,
    <<C as flow::Codec<'d>>::Buffer as flow::Buffer<'d>>::Credit,
    B,
>;
type Request<'d, H, C, P, B> = slot::Product<(), Id<'d>, H, Active<'d, C, P, B>>;

impl Single {
    pub const NEW: Self = Self {
        _thread: ThreadBound::NEW,
    };

    pub fn borrow<'a, 'd, H, C: flow::Codec<'d>, P: admit::Phase, B: admit::Extent, R>(
        value: &'a mut Request<'d, H, C, P, B>,
        run: impl for<'id> FnOnce(
            Loan<&'a mut Active<'d, C, P, B>, Stored<'id, ()>>,
            Ledger<'_, Stored<'id, ()>>,
        ) -> R,
    ) -> R {
        let origin = Stored(PhantomData);
        run(
            Loan {
                value: &mut value.body,
                origin,
            },
            Ledger::new(&mut (), origin),
        )
    }
}
