use crate::{conn::event, frame::numbers};
use sark_core::duplex::{self, input, machine};

pub(in crate::server::task) const fn finish_error(
    error: machine::FinishError,
) -> numbers::ErrorCode {
    match error {
        machine::FinishError::Finished | machine::FinishError::Closed => {
            numbers::ErrorCode::ProtocolError
        }
    }
}

/// H2 carrier storage using the protocol-neutral input reducer.
pub(in crate::server::task) type Input<'d, D> = input::State<'d, D, event::Buf<'d>>;

const _: () = {
    assert!(
        size_of::<Input<'static, duplex::Never>>()
            <= size_of::<event::Buf<'static>>()
                + size_of::<machine::Machine<'static, duplex::Never>>()
                + 8
    );
};
