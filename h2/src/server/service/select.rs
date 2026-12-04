use crate::{
    conn::{self, event},
    frame::numbers,
    server::{
        self, app, response,
        service::{self, BytesBody, Connection, Request, Route},
        task,
    },
    stream,
};
use dope::core::driver::{route::Identity, schedule::app::Work};
use dope::manifold::network::listener::conn::Id;
use o3::buffer::resident::bound;
use sark_core::{
    body,
    decode::Decode,
    life::mode::Disabled,
    manifold::{self, stream::Boundary},
};
use sark_http::{
    field::metadata::section::{self, state},
    payload::response::dispatch,
};
use std::{convert::Infallible, ops::ControlFlow};

pub(super) fn begin<'d, ID: Identity + 'd, H, B, P>(
    route: &Route<H, B>,
    head: state::RetainedHead<
        <<Route<H, B> as Decode<'d>>::Plan as section::Policy>::Block,
        state::Selected<<Route<H, B> as Decode<'d>>::Plan>,
    >,
    requests: &mut task::raw::Requests<service::raw::Incoming<'d>, 7>,
    conn: &mut Connection<'d, <Route<H, B> as Decode<'d>>::Plan, event::Ignore>,
    key: stream::Key,
    boundary: Boundary,
    owner: Id<'d, ID>,
    work: Work<'_, 'd>,
    limits: &server::Config,
    report: &mut P,
) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
where
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    for<'value> H: manifold::Invoke<'d, H, &'value mut Option<BytesBody<'d>>, Infallible>,
    B: bound::Bound + 'd,
    P: app::Diagnostic<Infallible, Id<'d, ID>>,
{
    let mode = &mut Disabled;
    let (head, length) = match route.try_head(head) {
        Ok(head) => head,
        Err(error) => {
            let (rows, account) = unsafe { requests.parts_mut() };
            if let Err(code) = unsafe {
                response::raw::Status::<service::raw::Phase>::queue::<_, (), _, _, _, 7, false>(
                    rows,
                    conn,
                    key,
                    limits.max_outbound_bytes,
                    error.status(),
                    service::raw::Phase::Status,
                    &mut Disabled,
                )
            } {
                let code = match rows.entry(key) {
                    Some(entry) => {
                        match unsafe { service::raw::close(entry.into_inner(), account, conn) } {
                            Ok(()) => code,
                            Err(error) => error.code(),
                        }
                    }
                    None => code,
                };
                conn.streams().cancel(key, code);
            }
            return Ok(ControlFlow::Continue(()));
        }
    };
    let (rows, credit) = unsafe { requests.parts_mut() };
    let work = (matches!(boundary, Boundary::End) && !rows.has_runnable()).then_some(work);
    unsafe {
        <Route<H, B> as task::raw::Select<'d, ID, 7, false>>::start::<
            service::raw::Phase,
            (),
            Request,
            body::Segmented,
            H,
            H,
            _,
            _,
            _,
            (),
        >(
            rows,
            credit,
            key,
            head.into(),
            length,
            usize::MAX,
            boundary,
            [service::raw::Phase::Open, service::raw::Phase::Ready],
            work,
            limits,
            conn,
            owner,
            &route.handler,
            (),
            mode,
            report,
        )
    }
}
