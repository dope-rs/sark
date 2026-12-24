use sark::pack::rows;

/// what is wrong with a request, and who is told
#[derive(Clone, Copy)]
pub(crate) enum Fault {
    Wire(crate::Code),
    Refuse(sark::Refusal),
}

impl Fault {
    /// what whoever asked is told, if his connection goes on
    pub(crate) fn refusal(self) -> crate::Result<sark::Refusal> {
        match self {
            Self::Wire(code) => Err(code),
            Self::Refuse(refusal) => Ok(refusal),
        }
    }
}

impl From<crate::Code> for Fault {
    fn from(code: crate::Code) -> Self {
        Self::Wire(code)
    }
}

impl From<sark::Refusal> for Fault {
    fn from(refusal: sark::Refusal) -> Self {
        Self::Refuse(refusal)
    }
}

impl From<rows::Fault> for Fault {
    fn from(fault: rows::Fault) -> Self {
        match fault {
            rows::Fault::Bad => Self::Wire(crate::Code::Message),
            rows::Fault::Broken => Self::Wire(crate::Code::Block),
            rows::Fault::Long => Self::Refuse(sark::Refusal::Head),
            rows::Fault::Unknown => Self::Refuse(sark::Refusal::Unknown),
        }
    }
}
