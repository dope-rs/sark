use sark::request;

pub trait Input<R = crate::Any>: Sized {
    const FLOWS: bool;

    fn take(call: crate::Call, request: &request::Request<'_>) -> Result<Self, crate::Status>;
}

impl<R: crate::Reader<T>, T: prost::Message + Default> Input<R> for T {
    const FLOWS: bool = false;

    #[inline(always)]
    fn take(call: crate::Call, request: &request::Request<'_>) -> Result<Self, crate::Status> {
        call.unary::<Self, R>(&request.body)
    }
}

impl<R, T: prost::Message + Default> Input<R> for crate::Streaming<T> {
    const FLOWS: bool = true;

    fn take(call: crate::Call, request: &request::Request<'_>) -> Result<Self, crate::Status> {
        use sark::request::Argument;
        use sark_fiber::Upload;
        Ok(Self::new(Upload::take(request, ())?, call))
    }
}
