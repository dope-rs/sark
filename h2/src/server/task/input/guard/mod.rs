pub(in crate::server) mod raw;

use crate::server::{ParsedHead, task::Connection};
use sark_core::route::{Schema, guard::Head};
use sark_http::{field::metadata::section::rules, method::Method};

pub(in crate::server) fn can_write<F: rules::Policy>(
    native: &mut Connection<'_, F>,
    maximum: usize,
) -> bool {
    native.protocol().queued() < maximum && native.protocol().is_idle()
}

fn view<'head, Q: Schema>(head: &'head ParsedHead<Q>, method: &'head Method) -> Head<'head> {
    let head = head.owner().borrow();
    Head::from_parts(method, head.form(), Some(head.path()), head.authority())
}
