use sark_grpc::{
    Status,
    client::{
        config::{Error, Limits, Output},
        session::{Create, Session},
    },
    protocol::section,
};
use sark_h2::{
    ServerRole, client,
    conn::{config, machine::Connection},
};

#[derive(Debug)]
pub enum Failure {
    Limits(Error),
    Carrier(config::Error),
    Server(config::Error),
    Create(Create),
    Ingress(Status),
}

pub struct Pair<'d> {
    limits: Limits,
    carrier: client::Plan<section::Plan>,
    server: Connection<'d, ServerRole>,
}

impl<'d> Pair<'d> {
    pub fn try_flow() -> Result<Self, Failure> {
        let limits = Limits::default()
            .try_calls(2)
            .map_err(Failure::Limits)?
            .try_bytes(8 * 1024)
            .map_err(Failure::Limits)?
            .try_output(Output::try_new(1).map_err(Failure::Limits)?)
            .map_err(Failure::Limits)?;
        let carrier =
            client::Plan::<section::Plan>::new(limits.calls()).map_err(Failure::Carrier)?;
        let server = Connection::<ServerRole>::with_config(config::Config {
            local_settings: config::Settings {
                initial_window_size: 0,
                ..config::Settings::DEFAULT
            },
            ..config::Config::default()
        })
        .map_err(Failure::Server)?;
        Ok(Self {
            limits,
            carrier,
            server,
        })
    }

    pub fn try_run<R>(
        self,
        run: impl for<'scope> FnOnce(
            Session<'scope, 'd>,
            Connection<'d, ServerRole>,
        ) -> R,
    ) -> Result<R, Failure> {
        Session::<o3::buffer::storage::Shared>::with_limits(self.carrier, self.limits, |mut client| {
            let mut server = self.server;
            let settings = server.output().first().to_vec();
            server.transfer().drain(settings.len());
            client.ingest(&settings).map_err(Failure::Ingress)?;
            Ok(run(client, server))
        })
        .map_err(Failure::Create)?
    }
}
