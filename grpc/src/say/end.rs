pub trait End {
    fn end(self) -> crate::Status;
}

impl End for () {
    fn end(self) -> crate::Status {
        crate::Status::ok("")
    }
}

impl<E: Into<crate::Status>> End for Result<(), E> {
    fn end(self) -> crate::Status {
        match self {
            Ok(()) => ().end(),
            Err(error) => error.into(),
        }
    }
}
