use crate::Reason;

pub mod bidi;
pub mod request;
pub mod response;
pub mod unary;

#[must_use = "pending admission must be retried or rejected"]
pub enum Admission<T> {
    Ready(T),
    Pending,
    Rejected(crate::Status),
}

impl<T> Admission<T> {
    pub fn into_result(self) -> Result<T, crate::Status> {
        match self {
            Self::Ready(value) => Ok(value),
            Self::Pending => Err(Self::reject()),
            Self::Rejected(status) => Err(status),
        }
    }

    pub fn reject() -> crate::Status {
        crate::Status::new(crate::Code::ResourceExhausted, Reason::RequestOwners)
    }
}

