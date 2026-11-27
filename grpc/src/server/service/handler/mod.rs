use crate::server::service::Response;

pub mod modes;
pub mod output;
pub mod unary;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Production {
    Idle,
    Ready,
}

const _: () = assert!(core::mem::size_of::<Production>() == core::mem::size_of::<bool>());
const _: () = assert!(core::mem::align_of::<Production>() == core::mem::align_of::<bool>());

#[derive(Copy, Clone, PartialEq, Eq)]
pub enum OutputState {
    Produced,
    Blocked,
    Pending,
    Complete,
}

impl OutputState {
    pub fn resolve(self, reply: &mut Response<'_>) -> Result<Self, crate::Status> {
        if reply.is_failed() { return Ok(Self::Complete); }
        let valid = match self {
            Self::Produced => reply.len() == 1 && !reply.is_finished(),
            Self::Blocked | Self::Pending => reply.is_empty() && !reply.is_finished(),
            Self::Complete => reply.is_empty(),
        };
        if !valid {
            return Err(crate::Status::new(crate::Code::Internal, crate::Reason::ResponsePerTurn));
        }
        if self == Self::Complete && !reply.is_finished() {
            reply.finish_with(crate::Status::ok());
        }
        Ok(self)
    }
}
