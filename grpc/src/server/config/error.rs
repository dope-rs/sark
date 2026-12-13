#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    Calls,
    MessageBytes,
    InputMessages,
    InputSegments,
    StreamWireBytes,
    ConnectionWireBytes,
    OutputMessages,
    OutputWireBytes,
}
