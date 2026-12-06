use crate::h1::chunk::Run;
use core::slice;

pub(super) const fn parts<'input>(run: &Run<'input>) -> (&'input [u8], bool) {
    let len = run.state & !Run::COMPLETE;
    // SAFETY: the framer constructed this two-word view from this input and its
    // consumed prefix. A slice length cannot set the high completion bit.
    (
        unsafe { slice::from_raw_parts(run.source.as_ptr(), len) },
        run.state & Run::COMPLETE != 0,
    )
}
