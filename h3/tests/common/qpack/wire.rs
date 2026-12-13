use core::{convert::Infallible, ops};

use crate::common::{
    conn::{build::Build, next_event},
    qpack::{NAME, VALUE, request},
    stream::Error,
};
use dope_quic::wire::stream::Id;
use o3::buffer::write::Sink as _;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{event::Event, io::Receive, options::plan},
    frame,
    qpack::encoder,
};
use sark_http::field::{
    head::Name,
    metadata::{
        block,
        hpack::huffman::source::Source,
        integer::{PrefixedInt, Width},
        section::{
            self,
            rules::{self, Disposition},
            state::decode::Head,
            storage::{Fields, Tag},
        },
        strings::Encoding,
    },
};

fn string<const N: u8>(
    (bytes, encoding): (&[u8], Encoding),
    prefix: u8,
    out: &mut Vec<u8>,
) -> Result<(), encoder::Error>
where
    PrefixedInt<N>: Width,
{
    match encoding {
        Encoding::Plain => {
            PrefixedInt::<N>::new(bytes.len() as u64).try_encode(prefix, out)?;
            out.write_slice(bytes)?;
        }
        Encoding::Huffman => {
            let measured = Source::new(bytes).try_measure()?;
            PrefixedInt::<N>::new(measured.encoded_len() as u64)
                .try_encode(prefix | 1 << N, out)?;
            measured.try_encode(out)?;
        }
    }
    Ok(())
}

pub struct Wire(pub Vec<u8>);

impl Wire {
    pub fn try_bad(encoding: Encoding) -> Result<Self, Build> {
        let mut block = request().map_err(Build::Fields)?;
        string::<3>((NAME, Encoding::Plain), 0x20, &mut block).map_err(Build::Fields)?;
        string::<7>((VALUE, encoding), 0, &mut block).map_err(Build::Fields)?;
        Self::try_frame(&block)
    }

    pub fn try_request(
        path: (&[u8], Encoding),
        name: (&[u8], Encoding),
        value: (&[u8], Encoding),
    ) -> Result<Self, Build> {
        let mut block = vec![0, 0, 0xd1, 0xd6, 0x50, 1, b'x', 0x51];
        string::<7>(path, 0, &mut block).map_err(Build::Fields)?;
        string::<3>(name, 0x20, &mut block).map_err(Build::Fields)?;
        string::<7>(value, 0, &mut block).map_err(Build::Fields)?;
        Self::try_frame(&block)
    }

    fn try_frame(block: &[u8]) -> Result<Self, Build> {
        let mut wire = Vec::new();
        frame::Payload::encode(frame::TYPE_HEADERS, block, &mut wire).map_err(Build::Frame)?;
        Ok(Self(wire))
    }

    pub fn try_head<P: rules::Policy>(
        &self,
        plan: &plan::Config,
    ) -> Result<Option<Head<P>>, Error> {
        let mut conn = plan
            .clone()
            .build::<P, rules::RejectPush, block::Plan>()
            .map_err(Error::Config)?;
        Receive::new(&mut conn)
            .append(Id::ZERO, &self.0, Boundary::More)
            .map_err(Error::Connection)?;
        Ok(match next_event(&mut conn).map_err(Error::Connection)? {
            Some(Event::Headers { head, .. }) => Some(head),
            _ => None,
        })
    }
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

#[derive(Default)]
pub struct Declared {
    stored: usize,
}

impl section::Policy for Declared {
    type Selection = usize;
    type Block = Fields;

    fn finish(self) -> Self::Selection {
        self.stored
    }
}

impl rules::Plan for Declared {
    type Inspect = Infallible;
    const SKIP_DISCARDED: bool = false;

    fn disposition(input: rules::Candidate<'_, Self>) -> Disposition<Self::Inspect> {
        let name = input.name();
        if name.starts_with(b":") || name.is_equal(b"x-name") {
            Disposition::Tagged(Tag::USER)
        } else {
            Disposition::Discard
        }
    }

    fn inspect(token: Self::Inspect, _: rules::Observation<'_, Self>) -> block::Validation {
        match token {}
    }

    fn commit(input: rules::Commit<'_, Self>) -> block::Validation {
        let (this, _, _) = input.store();
        this.stored += 1;
        block::Validation::Valid
    }
}
