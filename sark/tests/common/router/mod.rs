use sark::http::payload::response::status::Code;

#[sark::request]
pub struct EchoRequest {
    #[raw_body]
    pub payload: storage::Shared,
}

#[sark::response(raw)]
pub struct EchoResponse<B> {
    pub(crate) status: Code,
    pub(crate) body: B,
}

#[sark::request]
pub struct ParamReq {
    #[path]
    pub id: storage::Shared,
    #[raw_body]
    pub payload: storage::Shared,
}

#[sark::handler]
pub fn probe<#[body] B>(req: EchoRequest) -> EchoResponse<B> {
    EchoResponse {
        status: Code::OK,
        body: req.payload,
    }
}

sark::define_router! {
    pub ProbeRouter => {
        POST "/probe" => probe,
    }
}
