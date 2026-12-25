use sark::request;

pub trait Input<R = crate::Any>: Sized {
    /// it reads the messages of its call itself as they come
    const READS: bool;

    fn take(call: crate::Call, request: &request::Request<'_>) -> Result<Self, crate::Status>;
}

impl<R: crate::Reader<T>, T: prost::Message + Default> Input<R> for T {
    const READS: bool = false;

    #[inline(always)]
    fn take(call: crate::Call, request: &request::Request<'_>) -> Result<Self, crate::Status> {
        call.unary::<Self, R>(request)
    }
}

impl<R, T: prost::Message + Default> Input<R> for crate::Streaming<T> {
    const READS: bool = true;

    fn take(call: crate::Call, request: &request::Request<'_>) -> Result<Self, crate::Status> {
        use fiber::Upload;
        use sark::request::Argument;
        Ok(Self::new(Upload::take(request, ())?, call))
    }
}
