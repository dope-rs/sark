use core::array;
use std::{cell::Cell, net::Ipv4Addr, sync::Arc, time::Duration};

use dope::{core::io::socket::Listener, runtime::process};
use dope_tls::{config::keys::Identity, rustls, tls::client::Plan};
use sark::http::payload::response::dispatch::{Stream, chunk::Chunk};
use sark_fiber::Config;
use sark_fiber::fiber::{IntoStream as _, IterStream};
use sark_http::payload::response::status;

use crate::common::server;

pub const SEED: [u8; 32] = [11; 32];

pub const XML: &[u8] = b"<whoami><bookmaker_details/></whoami>";

#[sark_fiber::response(raw)]
pub struct XmlReply {
    pub status: status::Code,
    pub body: Vec<u8>,
}

#[sark_fiber::handler]
pub(crate) fn xml() -> XmlReply {
    XmlReply {
        status: status::Code::OK,
        body: XML.to_vec(),
    }
}

#[sark_fiber::handler]
pub(crate) fn chunk() -> Stream<IterStream<array::IntoIter<Chunk<'d>, 1>>> {
    [Chunk::from(b"ok")].into_stream()
}

sark_fiber::define_route! {
    pub(crate) TlsDispatch<'state>: server::State<'state> => {
        GET "/xml" => xml,
        GET "/chunk" => stream(capacity = 16) chunk,
    }
}

pub struct Keys([u8; 32]);

impl Keys {
    pub const fn new(seed: &[u8; 32]) -> Self {
        Self(*seed)
    }

    pub fn try_serve(
        context: process::Shutdown<'_>,
        listener: Listener,
    ) -> Result<(), server::Error> {
        let plan = server::Plan::new(listener.local_addr(), Duration::from_secs(5)).build();
        let faults = Cell::new(Vec::new());
        server::Plan::try_tls::<TlsDispatch, _>(
            plan.with_bound(listener),
            context,
            server::State(&faults),
            Config::new(server::MAX_CONNECTIONS),
            Self::new(&SEED),
        )?;
        let faults = faults.into_inner();
        if faults.is_empty() {
            Ok(())
        } else {
            Err(server::Error::Wire(faults))
        }
    }

    pub fn try_plan(&self) -> Result<Plan, dope_tls::Error> {
        Ok(Plan::from((self.try_client([])?, Ipv4Addr::LOCALHOST)))
    }

    pub fn try_client<const N: usize>(
        &self,
        alpn: [&[u8]; N],
    ) -> Result<Arc<rustls::ClientConfig>, dope_tls::Error> {
        let key = Identity::try_public(&self.0)?;
        let mut config = Identity::client(key)?;
        for name in alpn {
            config.alpn_protocols.push(name.to_vec());
        }
        Ok(Arc::new(config))
    }

    pub fn try_server<const N: usize>(
        self,
        alpn: [&[u8]; N],
        fragment: Option<usize>,
    ) -> Result<Arc<rustls::ServerConfig>, dope_tls::Error> {
        let mut config = Identity::from_seed(&self.0)?.server()?;
        for name in alpn {
            config.alpn_protocols.push(name.to_vec());
        }
        config.max_fragment_size = fragment;
        Ok(Arc::new(config))
    }
}
