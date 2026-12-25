use sark::{press, reply};
use std::{error, fmt};

/// how a call ended, and what its caller and the log are told of it
#[derive(Debug)]
pub struct Status {
    code: crate::Code,
    text: Text,
    details: Vec<u8>,
}

#[derive(Debug)]
enum Text {
    Message(String),
    Page(sark::Error),
    Decode(prost::DecodeError),
    Gzip(press::Fault),
}

impl Status {
    pub fn new(code: crate::Code, message: impl Into<String>) -> Self {
        Self {
            code,
            text: Text::Message(message.into()),
            details: Vec::new(),
        }
    }

    pub const fn code(&self) -> crate::Code {
        self.code
    }

    /// what the caller is told; `Display` is for the log and says the cause
    pub fn message(&self) -> &str {
        match &self.text {
            Text::Message(message) => message,
            Text::Page(error) => error.parts().1.unwrap_or_default(),
            Text::Decode(_) => "invalid protobuf message",
            Text::Gzip(press::Fault::Long) => "message too large",
            Text::Gzip(_) => "cannot decompress message",
        }
    }

    /// the bytes of a `google.rpc.Status`, no client understands others
    pub fn details(self, details: Vec<u8>) -> Self {
        Self { details, ..self }
    }

    pub fn ok(message: impl Into<String>) -> Self {
        Self::new(crate::Code::Ok, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(crate::Code::Cancelled, message)
    }

    pub fn unknown(message: impl Into<String>) -> Self {
        Self::new(crate::Code::Unknown, message)
    }

    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(crate::Code::InvalidArgument, message)
    }

    pub fn deadline_exceeded(message: impl Into<String>) -> Self {
        Self::new(crate::Code::DeadlineExceeded, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(crate::Code::NotFound, message)
    }

    pub fn already_exists(message: impl Into<String>) -> Self {
        Self::new(crate::Code::AlreadyExists, message)
    }

    pub fn permission_denied(message: impl Into<String>) -> Self {
        Self::new(crate::Code::PermissionDenied, message)
    }

    pub fn resource_exhausted(message: impl Into<String>) -> Self {
        Self::new(crate::Code::ResourceExhausted, message)
    }

    pub fn failed_precondition(message: impl Into<String>) -> Self {
        Self::new(crate::Code::FailedPrecondition, message)
    }

    pub fn aborted(message: impl Into<String>) -> Self {
        Self::new(crate::Code::Aborted, message)
    }

    pub fn out_of_range(message: impl Into<String>) -> Self {
        Self::new(crate::Code::OutOfRange, message)
    }

    pub fn unimplemented(message: impl Into<String>) -> Self {
        Self::new(crate::Code::Unimplemented, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(crate::Code::Internal, message)
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(crate::Code::Unavailable, message)
    }

    pub fn data_loss(message: impl Into<String>) -> Self {
        Self::new(crate::Code::DataLoss, message)
    }

    pub fn unauthenticated(message: impl Into<String>) -> Self {
        Self::new(crate::Code::Unauthenticated, message)
    }

    #[cold]
    pub(crate) fn short() -> Self {
        Self::internal("incomplete message")
    }

    #[cold]
    pub(crate) fn large() -> Self {
        Self::resource_exhausted("message too large")
    }

    #[cold]
    pub(crate) fn extra() -> Self {
        Self::unimplemented("unexpected second message")
    }

    #[cold]
    pub fn late() -> Self {
        Self::deadline_exceeded("deadline exceeded")
    }
}

impl From<sark::Error> for Status {
    fn from(error: sark::Error) -> Self {
        Self {
            code: error.parts().0.into(),
            text: Text::Page(error),
            details: Vec::new(),
        }
    }
}

impl From<sark::Status> for Status {
    fn from(status: sark::Status) -> Self {
        sark::Error::from(status).into()
    }
}

impl From<sark::Refusal> for Status {
    fn from(refusal: sark::Refusal) -> Self {
        let status = Self::from(refusal.status());
        let says = match refusal {
            sark::Refusal::Wrong(wrong) if status.code == crate::Code::InvalidArgument => {
                format!("invalid {}", wrong.name)
            }
            sark::Refusal::Large => "message too large".into(),
            sark::Refusal::Often(_) => "too many requests".into(),
            sark::Refusal::Method(_) => "expected POST".into(),
            _ => return status,
        };
        Self::new(status.code, says)
    }
}

impl From<prost::DecodeError> for Status {
    fn from(error: prost::DecodeError) -> Self {
        Self {
            code: crate::Code::Internal,
            text: Text::Decode(error),
            details: Vec::new(),
        }
    }
}

impl From<press::Fault> for Status {
    fn from(error: press::Fault) -> Self {
        Self {
            code: match error {
                press::Fault::Long | press::Fault::Memory => crate::Code::ResourceExhausted,
                press::Fault::Broken => crate::Code::Internal,
            },
            text: Text::Gzip(error),
            details: Vec::new(),
        }
    }
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "grpc-status {} ({:?}) ", self.code as u8, self.code)?;
        match &self.text {
            Text::Message(message) => f.write_str(message),
            Text::Page(error) => error.fmt(f),
            Text::Decode(error) => error.fmt(f),
            Text::Gzip(error) => error.fmt(f),
        }
    }
}

impl error::Error for Status {}

impl reply::Headers for Status {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        use sark::{header, reply::Field};
        self.code.write(lines);
        let text = self.message();
        if !text.is_empty() {
            lines.field(
                &const { Field::new(header!("grpc-message")) },
                &Escape(text),
            );
        }
        if self.code != crate::Code::Ok && !self.details.is_empty() {
            lines.field(
                &const { Field::new(header!("grpc-status-details-bin")) },
                &Binary(&self.details),
            );
        }
        if self.code == crate::Code::Unimplemented {
            lines.field(
                &const { Field::new(header!("grpc-accept-encoding")) },
                "gzip,identity",
            );
        }
    }
}

struct Escape<'a>(&'a str);

impl reply::Value for Escape<'_> {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        use o3::data::bytes::scan::PRINT;
        const PLAIN: u128 = PRINT & !(1 << b'%');
        let mut bytes = self.0.as_bytes();
        loop {
            use o3::{data::bytes::scan::Class, proof::decimal::Printer};
            let (plain, rest) = Class::<PLAIN, true>::cut(bytes);
            out.run(plain);
            let [byte, tail @ ..] = rest else { break };
            let [high, low] = Printer::hex(*byte).map(|digit| digit.to_ascii_uppercase());
            out.run([b'%', high, low]);
            bytes = tail;
        }
    }
}

struct Binary<'a>(&'a [u8]);

impl reply::Value for Binary<'_> {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        use o3::data::bytes::text::Base64;
        out.run(Base64::<false>(self.0));
    }
}

impl sark::Response for Status {
    #[cold]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        use crate::MEDIA;
        let error = (self.code != crate::Code::Ok).then(|| sark::Status::OK.cause(&self));
        let sent = out.trailers(self).empty(&MEDIA);
        match error {
            Some(error) => sent.caused(error),
            None => sent,
        }
    }
}
