/// what a frame did to its stream
#[derive(Clone, Copy)]
pub(crate) enum Went {
    Done,
    /// its row has something to do
    Open(u32),
    /// all of its answer is out, so many bytes of a body in it, and its request has not ended
    Early(u32),
    /// the stream is over
    Cut(crate::Code),
    /// the connection is over
    End(crate::Code),
}

// a register for what it is, one for how much
const _: () = assert!(size_of::<Went>() == 8);

impl From<crate::Fault> for Went {
    fn from(fault: crate::Fault) -> Self {
        match fault.stream {
            Some(_) => Self::Cut(fault.code),
            None => Self::End(fault.code),
        }
    }
}
