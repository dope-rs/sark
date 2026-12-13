use sark::core::http::payload::response::status::Code;
use sark_fiber::dual::{Error, Listen as _};
use std::{net::Ipv4Addr, path::Path};

#[sark::static_response(Code::OK, b"ok")]
struct Ready;

sark::define_task_route! {
    #[dual]
    App: () => {
        GET "/" => Ready,
    }
}

fn main() -> Result<(), Error> {
    let bind = (Ipv4Addr::LOCALHOST, 8443).into();
    App::try_pair::<64>(bind, Path::new("cert.pem"), Path::new("key.pem"))
}
