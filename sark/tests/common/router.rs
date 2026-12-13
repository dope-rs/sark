use sark::core::http::payload::response::status::Code;

#[sark::request]
pub struct EchoRequest {
    #[query("n", default = "0")]
    pub n: u64,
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
pub(crate) fn probe<#[body] B>(req: EchoRequest) -> EchoResponse<B> {
    EchoResponse {
        status: Code::OK,
        body: req.payload,
    }
}

sark::define_router! {
    pub(crate) ProbeRouter => {
        POST "/probe" => request(query) probe,
    }
}
