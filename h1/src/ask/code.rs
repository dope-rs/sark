/// what the first line of an answer says
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    /// 101, the connection becomes what was asked for
    Switch,
    /// another answer follows this one
    Info(u16),
    Status(sark::Status),
}

impl TryFrom<u16> for Code {
    type Error = sark::Refusal;

    fn try_from(code: u16) -> Result<Self, sark::Refusal> {
        match code {
            101 => Ok(Self::Switch),
            100..200 => Ok(Self::Info(code)),
            _ => sark::Status::from_u16(code)
                .map(Self::Status)
                .map_err(|_range| sark::Refusal::Bad),
        }
    }
}

impl From<Code> for u16 {
    fn from(code: Code) -> Self {
        match code {
            Code::Switch => 101,
            Code::Info(code) => code,
            Code::Status(status) => status.code().get(),
        }
    }
}
