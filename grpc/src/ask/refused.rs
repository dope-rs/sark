use sark::reply;

pub enum Refused {
    Page(sark::Refusal),
    Call(crate::Status),
}

impl Refused {
    pub fn new(wire: reply::Wire, refusal: sark::Refusal) -> Self {
        if wire == reply::Wire::One {
            return Self::Page(sark::Refusal::Version);
        }
        match refusal {
            sark::Refusal::Large => Self::Call(crate::Status::large()),
            sark::Refusal::Often(_) => {
                Self::Call(crate::Status::resource_exhausted("too many requests"))
            }
            sark::Refusal::Method(_) => Self::Call(crate::Status::verb()),
            refusal => Self::Page(refusal),
        }
    }
}

impl sark::Response for Refused {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        match self {
            Self::Page(refusal) => refusal.send(out),
            Self::Call(status) => status.send(out),
        }
    }
}
