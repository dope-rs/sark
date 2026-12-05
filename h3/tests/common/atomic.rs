use dope_quic::wire::{stream::Id, varint};
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection,
        event::Event,
        io::Receive,
        options::{self, Config},
    },
    frame::Settings,
};
use sark_http::field::metadata::block;
use sark_http::field::metadata::block::Connect;

use crate::common::conn::{build::Settings as _, next_event};

pub struct Setup {
    egress: options::Egress,
}

impl Setup {
    pub fn with_writes(writes: usize) -> Self {
        Self {
            egress: options::Egress {
                write_capacity: writes,
                ..options::Egress::default()
            },
        }
    }

    pub fn new(writes: usize, wire: usize, resident: usize) -> Self {
        Self {
            egress: options::Egress {
                write_capacity: writes,
                wire_bytes: wire,
                resident_bytes: resident,
            },
        }
    }

    pub fn try_build<'d>(
        self,
    ) -> Result<
        Connection<
            'd,
            sark_http::field::metadata::section::rules::RetainRaw,
            sark_http::field::metadata::section::rules::RejectPush,
            block::Plan,
        >,
        options::Error,
    > {
        Connection::<_, _, block::Plan>::with_config(Config {
            egress: self.egress,
            ..Config::default()
        })
    }
}

pub fn dynamic_sender<'d>(
    writes: usize,
    bytes: usize,
) -> Connection<
    'd,
    sark_http::field::metadata::section::rules::RetainRaw,
    sark_http::field::metadata::section::rules::RejectPush,
    block::Plan,
> {
    let mut conn = Setup::new(writes, bytes, options::Egress::default().resident_bytes)
        .try_build()
        .expect("dynamic configuration");
    conn.control()
        .open_encoder(Id::try_from(3_u64).expect("encoder stream"))
        .expect("open encoder");
    conn.events()
        .poll_write()
        .expect("encoder write")
        .expect("encoder prefix");
    let peer = Settings::new(
        varint::VarInt::from_u16(256),
        None,
        varint::VarInt::from_u8(1),
        Connect::Disabled,
    );
    Receive::new(&mut conn)
        .owned(
            Id::try_from(2_u64).expect("control stream"),
            peer.try_wire().expect("SETTINGS wire"),
            Boundary::More,
        )
        .expect("peer SETTINGS");
    assert!(matches!(
        next_event(&mut conn).expect("SETTINGS event"),
        Some(Event::Settings(settings)) if settings == peer
    ));
    conn.control().set_capacity(256).expect("table capacity");
    conn.events()
        .poll_write()
        .expect("capacity write")
        .expect("capacity instruction");
    conn
}
