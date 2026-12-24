/// what a frame did to its stream
#[derive(Clone, Copy)]
pub(crate) enum Went {
    Done,
    /// its row has something to do
    Open(u8),
    /// the stream is over
    Cut(crate::Code),
    /// the connection is over
    End(crate::Code),
}

const _: () = assert!(size_of::<Went>() == 2);

impl From<crate::Fault> for Went {
    fn from(fault: crate::Fault) -> Self {
        match fault.stream {
            Some(_) => Self::Cut(fault.code),
            None => Self::End(fault.code),
        }
    }
}
