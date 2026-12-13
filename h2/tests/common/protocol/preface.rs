use sark_core::http::{
    field::metadata::block::{Initial, Plan, Response},
    preface::CLIENT,
};
use sark_h2::conn::{self, config, event::Event, machine::Connection};

use crate::common::protocol::Session;

#[derive(Debug)]
pub enum Error {
    Config(config::Error),
    Transfer(conn::Error),
    Preface,
    Settings,
}

pub struct Preface<'a>(&'a [u8]);

impl<'a> Preface<'a> {
    pub fn new(settings: &'a [u8]) -> Self {
        Self(settings)
    }

    pub fn try_start<'d>() -> Result<Connection<'d, Plan>, Error> {
        let mut conn = Connection::try_new().map_err(Error::Config)?;
        conn.consume(usize::MAX);
        let _ = conn.ingress().ingest(CLIENT).map_err(Error::Transfer)?;
        Self::try_complete(&mut conn)?;
        Ok(conn)
    }

    fn try_complete<R: Initial>(conn: &mut Connection<R>) -> Result<(), Error> {
        match Session::new(conn).try_event().map_err(Error::Transfer)? {
            Some(Event::PrefaceComplete) => Ok(()),
            _ => Err(Error::Preface),
        }
    }

    fn try_settings<R: Initial>(conn: &mut Connection<R>) -> Result<(), Error> {
        match Session::new(conn).try_event().map_err(Error::Transfer)? {
            Some(Event::SettingsApplied) => {
                conn.consume(usize::MAX);
                Ok(())
            }
            _ => Err(Error::Settings),
        }
    }

    pub fn try_server(self, conn: &mut Connection<Plan>) -> Result<(), Error> {
        conn.consume(usize::MAX);
        let mut preface = CLIENT.to_vec();
        preface.extend_from_slice(self.0);
        let _ = conn.ingress().ingest(&preface).map_err(Error::Transfer)?;
        Self::try_complete(conn)?;
        Self::try_settings(conn)
    }

    pub fn try_client(self, conn: &mut Connection<Response>) -> Result<(), Error> {
        Self::try_complete(conn)?;
        conn.consume(usize::MAX);
        let _ = conn.ingress().ingest(self.0).map_err(Error::Transfer)?;
        Self::try_settings(conn)
    }
}
