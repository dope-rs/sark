use std::borrow::Cow;

use o3::{
    alloc,
    buffer::{
        storage::{BuildError, Owned, Shared},
        write::{Commit, Sink as _, SpareExt as _, consume},
    },
};
use sark_core::{
    http::field::{self, storage},
    literal,
};

use crate::client;

pub(in crate::client) const MAX_BYTES: usize = 16 * 1024;

const OWNED_REQUEST_FIELDS: [&str; 9] = [
    "host",
    "user-agent",
    "accept",
    "upgrade",
    "sec-websocket-version",
    "sec-websocket-key",
    "connection",
    "content-length",
    "transfer-encoding",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Name(field::Error),
    Value(field::Error),
    Unsupported(crate::upgrade::Negotiation),
    Reserved {
        index: usize,
    },
    Length {
        current: usize,
        additional: usize,
        maximum: usize,
    },
    Build(BuildError<consume::Error>),
}

pub struct Field<N = String, V = String> {
    name: field::Name<N>,
    value: field::Value<V>,
}

#[must_use = "a handshake request must be finished or rejected"]
pub struct Request<'a> {
    config: &'a client::Config,
    key: &'a [u8; 24],
}

#[must_use = "an encoded handshake request must be submitted"]
#[repr(transparent)]
pub struct Encoded {
    bytes: Shared,
}

struct Plan<'a, 'request, N, V, R> {
    request: Request<'request>,
    added: &'a [Field<N, V>],
    removed: &'a [R],
}

impl<N: storage::Text, V: storage::Text> Field<N, V> {
    pub fn new(name: N, value: V) -> Result<Self, Error> {
        let name = field::Name::new(name).map_err(Error::Name)?;
        if let Some(header) = crate::upgrade::Negotiation::from_name(name.as_str().as_bytes()) {
            return Err(Error::Unsupported(header));
        }
        if let Some(index) = OWNED_REQUEST_FIELDS
            .iter()
            .position(|owned| name.as_str().eq_ignore_ascii_case(owned))
        {
            return Err(Error::Reserved { index });
        }
        let value = field::Value::new(value).map_err(Error::Value)?;
        Ok(Self { name, value })
    }

    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    pub fn value(&self) -> &str {
        self.value.as_str()
    }

    fn slices(&self) -> [&[u8]; 4] {
        [
            self.name().as_bytes(),
            b": ",
            self.value().as_bytes(),
            b"\r\n",
        ]
    }
}

impl Field<Cow<'_, str>, Cow<'_, str>> {
    pub(in crate::client) fn try_owned(self) -> Result<Field, alloc::Exhausted> {
        Ok(Field {
            name: self.name.try_owned()?,
            value: self.value.try_owned()?,
        })
    }
}

impl<'request> Request<'request> {
    pub(in crate::client) const fn new(
        config: &'request client::Config,
        key: &'request [u8; 24],
    ) -> Self {
        Self { config, key }
    }

    pub(in crate::client) fn validate(
        config: &'request client::Config,
    ) -> Result<(), client::Error> {
        const KEY: [u8; 24] = [0; 24];

        let added = &[] as &[Field<&str, &str>];
        Self::new(config, &KEY)
            .plan(added, &[] as &[&str])
            .measure()?;
        Ok(())
    }

    pub fn finish(self) -> Result<Encoded, client::Error> {
        let added = &[] as &[Field<&str, &str>];
        self.finish_with(added, &[] as &[&str])
    }

    pub fn finish_with<N, V, R>(
        self,
        added: &[Field<N, V>],
        removed: &[R],
    ) -> Result<Encoded, client::Error>
    where
        N: storage::Text,
        V: storage::Text,
        R: storage::Text,
    {
        self.plan(added, removed).encode()
    }

    fn plan<'a, N, V, R>(
        self,
        added: &'a [Field<N, V>],
        removed: &'a [R],
    ) -> Plan<'a, 'request, N, V, R> {
        Plan {
            request: self,
            added,
            removed,
        }
    }
}

impl Encoded {
    pub(in crate::client) fn into_shared(self) -> Shared {
        self.bytes
    }
}

impl<N: storage::Text, V: storage::Text, R: storage::Text> Plan<'_, '_, N, V, R> {
    fn encode(self) -> Result<Encoded, client::Error> {
        let capacity = self.measure()?;
        let mut bytes = Owned::try_with(capacity)
            .map_err(BuildError::from)
            .map_err(Error::Build)?;
        let mut out = bytes.spare();
        for chunk in self.chunks() {
            out.write_slice(chunk)
                .map_err(BuildError::Build)
                .map_err(Error::Build)?;
        }
        Commit::commit(out);
        Ok(Encoded {
            bytes: bytes.freeze(),
        })
    }

    fn measure(&self) -> Result<usize, Error> {
        let mut total = 0usize;
        for bytes in self.chunks() {
            total = total
                .checked_add(bytes.len())
                .filter(|next| *next <= MAX_BYTES)
                .ok_or(Error::Length {
                    current: total,
                    additional: bytes.len(),
                    maximum: MAX_BYTES,
                })?;
        }
        Ok(total)
    }

    fn chunks(&self) -> impl Iterator<Item = &[u8]> {
        let default = literal!(field::Value::try_bytes(b"sark-ws/0.1")).get();
        let prefix: [&[u8]; 10] = [
            b"GET ",
            self.request.config.path().as_bytes(),
            b" HTTP/1.1\r\nHost: ",
            self.request.config.host().as_bytes(),
            b"\r\nUser-Agent: ",
            self.request
                .config
                .handshake
                .user_agent
                .as_ref()
                .map_or(default, field::Value::as_bytes),
            b"\r\nAccept: */*",
            b"\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ",
            self.request.key,
            b"\r\nConnection: Upgrade\r\n",
        ];
        let fields = self
            .request
            .config
            .handshake
            .headers
            .iter()
            .map(Field::slices)
            .chain(self.added.iter().map(Field::slices))
            .filter(|field| {
                !self
                    .removed
                    .iter()
                    .any(|name| field[0].eq_ignore_ascii_case(name.as_str().as_bytes()))
            })
            .flatten();
        prefix.into_iter().chain(fields).chain([b"\r\n".as_slice()])
    }
}

const _: () = {
    assert!(core::mem::size_of::<field::Name<String>>() == core::mem::size_of::<String>());
    assert!(core::mem::size_of::<field::Value<String>>() == core::mem::size_of::<String>());
    assert!(core::mem::size_of::<Field>() == 2 * core::mem::size_of::<String>());
    assert!(core::mem::size_of::<Request<'static>>() == 2 * core::mem::size_of::<usize>());
    assert!(
        core::mem::size_of::<Plan<'static, 'static, &'static str, &'static str, &'static str>>()
            == 6 * core::mem::size_of::<usize>()
    );
    assert!(core::mem::size_of::<Encoded>() == core::mem::size_of::<Shared>());
    assert!(core::mem::size_of::<Error>() <= 4 * core::mem::size_of::<usize>());
};
