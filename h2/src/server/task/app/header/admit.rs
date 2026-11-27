use dope::{core::driver::route::Identity, manifold::network::listener::conn::Id};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, machine::Connection},
    server::{state::Transitions, task::{Application, app::drive::{Drive, Input}, ingress}},
};

impl<'d, ID: Identity + 'd, R: Application<'d, ID>, Q: Transitions<Id<'d, ID>>>
    Drive<'_, 'd, ID, R, Q>
{
    pub(in crate::server::task::app) fn admit_next<F: rules::Policy>(
        mut self,
        connection: &mut Connection<'d, crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
        report: &mut impl crate::server::app::Response<Id<'d, ID>>,
    ) -> Result<(), conn::Error> {
        let book = &mut *self.state;
        let Some((selected, admission_ready, build_ready, credit)) = (ingress::Data {
            entries: &mut book.incoming,
            ready: &mut book.build_ready,
            admission: &mut book.admission_ready,
            credit: &mut book.body_credit,
        }).take_route() else {
            return Ok(());
        };
        credit.scope(|mut ledger| {
            let mut selected = std::mem::ManuallyDrop::new(selected);
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut native = Input {
                conn: self.conn,
                parent: self.parent,
                limits: self.limits,
                tasks: self.tasks,
                index: self.index,
                native: connection,
                responses: &mut book.responses,
                build_ready,
                admission_ready,
                origin: std::marker::PhantomData,
            };
            R::admit_incoming(self.router.as_mut(), input, &mut ledger, &mut native, self.mode, report)
        })
    }
}
