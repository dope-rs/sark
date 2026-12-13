use core::{convert::Infallible, ops};

use o3::{alloc, buffer::storage::Shared};
use sark_core::http::field::metadata::{
    block::{self, Connect},
    map::record::Entry,
    section::{
        self,
        rules::{self, Disposition, Push},
        storage::{Fault, Fields, Tag},
    },
};
use sark_h2::{
    conn::{
        config,
        config::{Config, capacity::Payload},
        machine::Connection,
    },
    frame::{
        self,
        numbers::{ErrorCode, ParseError},
    },
    stream::Id,
};

use crate::common::{
    hpack,
    protocol::{
        ReplyError, Session,
        session::{Frame, Wire},
    },
};

#[derive(Debug)]
pub enum Build {
    Encode(alloc::Error),
    Parse(ParseError),
    Increment(u32),
    HeaderLength(usize),
    Settings {
        ack: frame::Ack,
        bytes: usize,
    },
    GoAway {
        stream: Id,
        bytes: usize,
    },
    Continuation {
        stream: Id,
        bytes: usize,
    },
    Length {
        bytes: usize,
        padding: u8,
    },
    Stream(u32),
    Push {
        stream: Id,
        promised: Id,
        bytes: usize,
    },
    Data {
        stream: Id,
        bytes: usize,
    },
}

#[derive(Default)]
pub struct Declared {
    bytes: usize,
}

impl section::Policy for Declared {
    type Selection = usize;
    type Block = Fields;

    fn finish(self) -> usize {
        self.bytes
    }
}

impl rules::Plan for Declared {
    type Inspect = Infallible;
    const SKIP_DISCARDED: bool = false;

    fn disposition(input: rules::Candidate<'_, Self>) -> Disposition<Self::Inspect> {
        let (name, _) = input.identify();
        if name.starts_with(b":") || name.is_equal(b"content-length") || name.is_equal(b"x-name") {
            Disposition::Tagged(Tag::USER)
        } else {
            Disposition::Discard
        }
    }

    fn inspect(token: Self::Inspect, _: rules::Observation<'_, Self>) -> block::Validation {
        match token {}
    }

    /// Every committed field retains the USER tag admitted by disposition.
    fn commit(input: rules::Commit<'_, Self>) -> block::Validation {
        let (this, _, range) = input.store();
        this.bytes += range.len();
        block::Validation::Valid
    }
}

#[derive(Clone, Copy)]
pub struct Authority;

impl Push for Authority {
    const SCHEMES: Option<&[&[u8]]> = Some(&[b"https"]);
    const AUTHORITIES: Option<&[&[u8]]> = Some(&[b"example.test"]);
}

#[derive(Default)]
pub struct Stable {
    path: Option<ops::Range<usize>>,
    name: Option<ops::Range<usize>>,
}

impl section::Policy for Stable {
    type Selection = (Option<ops::Range<usize>>, Option<ops::Range<usize>>);
    type Block = Fields;

    fn finish(self) -> Self::Selection {
        (self.path, self.name)
    }
}

impl rules::Plan for Stable {
    type Inspect = Infallible;
    const SKIP_DISCARDED: bool = true;

    fn disposition(input: rules::Candidate<'_, Self>) -> Disposition<Self::Inspect> {
        use sark_core::http::field::head::Name;
        let (name, known) = input.identify();
        match known {
            Name::Path => Disposition::Tagged(Tag::PATH),
            Name::Regular if name.is_equal(b"x-name") => Disposition::Tagged(Tag::USER),
            _ => Disposition::Discard,
        }
    }

    fn inspect(token: Self::Inspect, _: rules::Observation<'_, Self>) -> block::Validation {
        match token {}
    }

    /// Admission carries PATH or USER; CONNECT alone adds intrinsic AUTHORITY.
    fn commit(input: rules::Commit<'_, Self>) -> block::Validation {
        let (this, mode, range) = input.store();
        match mode {
            Tag::PATH => this.path = Some(range),
            Tag::USER => this.name = Some(range),
            _ => {}
        }
        block::Validation::Valid
    }
}

impl Stable {
    #[track_caller]
    pub fn try_check(fields: &Fields, expected: &[(Tag, &[u8])]) -> Result<(), Fault> {
        let mut actual = fields.iter_from(0)?;
        let mut len = 0;
        for &(tag, value) in expected {
            std::assert_matches!(actual.next().transpose()?, Some((stored, _, bytes)) if (stored, bytes) == (tag, value));
            len += Tag::PREFIX_LEN + value.len();
        }
        assert!(actual.next().transpose()?.is_none());
        assert_eq!(fields.as_bytes().len(), len);
        Ok(())
    }
}

pub struct Settings {
    config: Config,
}

impl Settings {
    #[track_caller]
    pub fn try_denied<A: Push, P: rules::Policy>(fields: &[Entry<'_>]) -> Result<(), ReplyError> {
        let mut conn =
            Connection::<block::Response, P, Shared, A>::try_new().map_err(ReplyError::Config)?;
        Session::new(&mut conn)
            .try_prime()
            .map_err(ReplyError::Protocol)?;
        Session::new(&mut conn)
            .try_start()
            .map_err(ReplyError::Protocol)?;
        let block = hpack::Fields::new(fields)
            .try_encode()
            .map_err(ReplyError::Hpack)?;
        Session::new(&mut conn)
            .try_feed(Frame::new(1, &block).try_push(2, frame::Block::End))
            .map_err(ReplyError::Frame)?;
        assert!(conn.next_event().is_none());
        Wire::new(conn.protocol().output().0)
            .assert_reset(Id::FIRST_SERVER, ErrorCode::ProtocolError);
        assert!(conn.state().streams().get(Id::FIRST_SERVER).is_none());
        Ok(())
    }

    pub fn try_trailers<'d>() -> Result<Connection<'d, block::Plan>, ReplyError> {
        let payload = Payload::new(1, 1)
            .map_err(config::Error::PayloadCapacity)
            .map_err(ReplyError::Config)?;
        Self {
            config: Config {
                stream_capacity: 4,
                payload_capacity: payload,
                ..Config::default()
            },
        }
        .try_connect()
    }

    pub fn limited(max: u32) -> Self {
        Self {
            config: Config {
                local_settings: config::Settings {
                    max_header_list_size: Some(max),
                    ..config::Settings::DEFAULT
                },
                recv_window_target: 65_535,
                ..Config::default()
            },
        }
    }
    pub fn extended() -> Self {
        Self {
            config: Config {
                local_settings: config::Settings {
                    enable_connect_protocol: Connect::Enabled,
                    ..config::Settings::DEFAULT
                },
                recv_window_target: 65_535,
                ..Config::default()
            },
        }
    }
    pub fn try_connect<'d, R: block::Initial, A: Push>(
        self,
    ) -> Result<Connection<'d, R, rules::RetainRaw, Shared, A>, ReplyError> {
        let mut conn = Connection::<R, rules::RetainRaw, Shared, A>::with_config(self.config)
            .map_err(ReplyError::Config)?;
        Session::new(&mut conn)
            .try_prime()
            .map_err(ReplyError::Protocol)?;
        Ok(conn)
    }
}

pub struct Request<'a> {
    extra: &'a [(&'a [u8], &'a [u8])],
}

impl<'a> Request<'a> {
    pub const fn new(extra: &'a [(&'a [u8], &'a [u8])]) -> Self {
        Self { extra }
    }
    pub fn try_encode(self) -> Result<Vec<u8>, hpack::Build> {
        let mut fields = hpack::GET.to_vec();
        for (name, value) in self.extra {
            fields.push(Entry::new(name, value));
        }
        hpack::Fields::new(&fields).try_encode()
    }
    pub fn size(self) -> u32 {
        hpack::GET
            .into_iter()
            .chain(
                self.extra
                    .iter()
                    .map(|(name, value)| Entry::new(name, value)),
            )
            .map(|field| field.name.len() + field.value.len() + 32)
            .sum::<usize>() as u32
    }
}
