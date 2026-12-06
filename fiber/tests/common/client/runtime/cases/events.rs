use std::net::SocketAddr;

use sark_client::{config::Config, protocol::response::Event};

use crate::common::client::{
    Shutdown,
    runtime::{cases::stream::Exchange, pools},
};

#[derive(Debug)]
pub struct Capture {
    pub status: u16,
    pub body: Vec<u8>,
    pub trailers: usize,
    pub info: usize,
}

impl Capture {
    pub fn read(addr: SocketAddr, path: &str) -> Self {
        let config = Config::try_new("127.0.0.1").expect("HTTP host");
        pools::Plan::new(addr, config, 1, 1)
            .expect("HTTP client plan")
            .enter(
                (),
                |mut app| {
                    let result: Result<Self, Exchange<'_>> = (|| {
                        app.wait().map_err(Exchange::Wait)?;
                        let mut stream = app
                            .app
                            .drive(app.handle.stream_get(path))
                            .map_err(Exchange::Drive)?
                            .map_err(Exchange::from)?;
                        let mut status = None;
                        let mut body = Vec::new();
                        let mut trailers = 0;
                        let mut info = 0;
                        while let Some(event) =
                            app.app.drive(&mut stream).map_err(Exchange::Drive)?
                        {
                            match event.map_err(Exchange::from)? {
                                Event::Informational(_) => info += 1,
                                Event::Head(head) => status = Some(head.status().as_u16()),
                                Event::Data(data) => body.extend_from_slice(data.as_slice()),
                                Event::Trailers(fields) => {
                                    trailers += fields
                                        .as_bytes()
                                        .iter()
                                        .filter(|&&byte| byte == b'\n')
                                        .count();
                                }
                            }
                        }
                        Ok(Self {
                            status: status.ok_or(Exchange::Head(None))?,
                            body,
                            trailers,
                            info,
                        })
                    })();
                    result.expect("HTTP response")
                },
                &mut Shutdown,
            )
    }
}
