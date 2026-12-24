use crate::talk;
use dope::timer;
use dope_manifold::io;
use dope_quic::{app, codec, stream};
use sark::reply;
use std::ops;

/// our stream and its SETTINGS: no rows are kept, nobody waits for one, the greatest head
const HELLO: Option<[u8; 12]> = {
    use dope_quic::codec::Varint;
    use sark::head::LIMIT;
    match Varint::most(LIMIT as u64).wide() {
        Some([a, b, c, d]) => Some([0, 4, 9, 1, 0, 7, 0, 6, a, b, c, d]),
        None => None,
    }
};

const _: () = assert!(HELLO.is_some());

/// the streams of a peer that last, by their place in `Theirs`: RFC 9114 6.2 and RFC 9204 4.2
const CONTROL: usize = 0;
const ENCODER: usize = 1;
const DECODER: usize = 2;
/// the stream of a push, which only a server opens
const PUSH: u64 = 1;
/// the settings of RFC 9114 7.2.4.1 that only HTTP/2 has
const OLD: ops::RangeInclusive<u64> = 2..=5;
/// RFC 9220 and RFC 9297, each a yes or a no
const CONNECT: u64 = 8;
const DATAGRAM: u64 = 0x33;

/// what the peer has said on its own streams
struct Theirs {
    streams: [Option<stream::Id>; 3],
    first: bool,
    skip: u64,
    most: u64,
    away: u64,
}

/// what a connection has beside its requests
pub(crate) struct Control {
    /// our stream, and whether it has said its word
    pub hello: Option<stream::Id>,
    is_told: bool,
    theirs: Theirs,
    pub quota: sark::Quota,
    pub queue: talk::Queue,
}

impl Control {
    pub(crate) fn new() -> Self {
        Self {
            hello: None,
            is_told: false,
            theirs: Theirs {
                streams: [None; 3],
                first: true,
                skip: 0,
                most: 0,
                away: u64::MAX,
            },
            quota: sark::Quota::NEW,
            queue: talk::Queue::default(),
        }
    }

    pub(crate) fn cut(&mut self, id: stream::Id, now: timer::Tick) -> crate::Result<()> {
        if id.side() == dope_quic::stream::Side::Server || self.theirs.streams.contains(&Some(id)) {
            return Err(crate::Code::Critical);
        }
        self.queue.leave(id);
        Ok(self.quota.charge(sark::Cost::Reset, now)?)
    }

    pub(crate) fn turn<'w, O: io::Out<'w, reply::Load>>(
        &mut self,
        stream: &mut app::Hold,
        wire: &mut io::Io<'w, '_, O>,
    ) -> crate::Result<io::Pause> {
        use crate::qpack::{decoder, encoder};
        use dope_manifold::io::{Seen, Step};
        let id = stream.id;
        if id.side() == dope_quic::stream::Side::Server {
            if !self.is_told {
                let mut space = wire.out.space();
                if space.put(HELLO.as_slice().as_flattened()).is_err() {
                    return Ok(wire.out.tide().full().into());
                }
                self.is_told = true;
            }
            return Ok(Step::Rest.into());
        }
        let Seen { ended, now, .. } = wire.seen;
        let input = &mut wire.input;
        let kind = match self
            .theirs
            .streams
            .iter()
            .position(|slot| *slot == Some(id))
        {
            Some(kind) => kind,
            None => {
                let mut reader = codec::Reader::new(input.bytes());
                let Ok(kind) = reader.varint() else {
                    return Ok(if ended { Step::Close } else { Step::Read }.into());
                };
                let width = input.bytes().len() - reader.left();
                input.take(width);
                let at = match kind.get() {
                    0 => CONTROL,
                    2 => ENCODER,
                    3 => DECODER,
                    PUSH => return Err(crate::Code::Creation),
                    _ => {
                        self.quota.charge(sark::Cost::Frame, now)?;
                        stream.stop(crate::Code::Creation.into());
                        return Ok(Step::Close.into());
                    }
                };
                if self.theirs.streams[at].replace(id).is_some() {
                    return Err(crate::Code::Creation);
                }
                at
            }
        };
        if ended {
            return Err(crate::Code::Critical);
        }
        match kind {
            CONTROL => self.read(input, stream.bi, now)?,
            ENCODER => encoder(input)?,
            _ => decoder(input)?,
        }
        let is_over = kind != CONTROL || !self.theirs.first && self.theirs.skip == 0;
        let step = if input.is_empty() && is_over {
            Step::Rest
        } else {
            Step::Read
        };
        Ok(step.into())
    }

    fn read(
        &mut self,
        input: &mut io::Input<'_>,
        streams: u64,
        now: timer::Tick,
    ) -> crate::Result<()> {
        while !input.is_empty() {
            use crate::{Front, Kind};
            if self.theirs.skip != 0 {
                use crate::front::skip;
                if !skip(input, &mut self.theirs.skip, false)? {
                    break;
                }
                continue;
            }
            let Some(header) = Front::read(input.bytes(), false)? else {
                break;
            };
            if self.theirs.first && !matches!(header.kind, Kind::Settings) {
                return Err(crate::Code::Missing);
            }
            match header.kind {
                Kind::Data | Kind::Headers | Kind::Promise | Kind::Old => {
                    return Err(crate::Code::Order);
                }
                Kind::Settings if !self.theirs.first => return Err(crate::Code::Order),
                Kind::Cancel | Kind::Goaway | Kind::Most if header.size > 8 => {
                    return Err(crate::Code::Frame);
                }
                Kind::Other => {
                    input.take(header.width);
                    self.theirs.skip = header.size;
                }
                kind => {
                    let whole = header.whole().ok_or(crate::Code::Load)?;
                    let Some(bytes) = input.take(whole) else {
                        break;
                    };
                    let mut reader = codec::Reader::new(&bytes[header.width..]);
                    if let Kind::Settings = kind {
                        self.settings(&mut reader, now)?;
                        self.theirs.first = false;
                        continue;
                    }
                    let id = reader.varint().map_err(|_error| crate::Code::Frame)?.get();
                    if !matches!(kind, Kind::Update | Kind::Pushed) && !reader.is_empty() {
                        return Err(crate::Code::Frame);
                    }
                    match kind {
                        Kind::Goaway if id <= self.theirs.away => self.theirs.away = id,
                        Kind::Most if id >= self.theirs.most => self.theirs.most = id,
                        Kind::Update if id & 3 == 0 && id >> 2 < streams => {}
                        _ => return Err(crate::Code::Id),
                    }
                }
            }
        }
        Ok(())
    }

    fn settings(&mut self, reader: &mut codec::Reader<'_>, now: timer::Tick) -> crate::Result<()> {
        let mut seen = 0u64;
        let mut high = Vec::new();
        while !reader.is_empty() {
            self.quota.charge(sark::Cost::Frame, now)?;
            let key = reader.varint().map_err(|_error| crate::Code::Frame)?.get();
            let value = reader.varint().map_err(|_error| crate::Code::Frame)?.get();
            if OLD.contains(&key) || matches!(key, CONNECT | DATAGRAM) && value > 1 {
                return Err(crate::Code::Settings);
            }
            if key < 64 {
                let bit = 1 << key;
                if seen & bit != 0 {
                    return Err(crate::Code::Settings);
                }
                seen |= bit;
            } else if high.contains(&key) {
                return Err(crate::Code::Settings);
            } else {
                high.push(key);
            }
        }
        Ok(())
    }
}
