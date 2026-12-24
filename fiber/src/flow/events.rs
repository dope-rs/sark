use crate::flow::piece;
use o3::data::bytes::write;
use sark::{head, reply, request};
use std::{marker, pin, task};

static MEDIA: reply::Media = reply::Media::new("text/event-stream");

/// an answer of server-sent events
pub struct Events(crate::Stream);

struct Fresh;

impl reply::Headers for Fresh {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        let field = const {
            use sark::{head::Name, reply::Field};
            &Field::new(Name::new("cache-control"))
        };
        lines.field(field, "no-cache");
    }
}

impl<'a> head::Fields<'a> for Events {
    type Slots = ();
    type Held = head::Own<()>;
}

impl<'a> request::Argument<'a> for Events {
    const FLOWS: bool = true;
    const WRITES: bool = true;

    fn take(request: &request::Request<'a>, (): ()) -> Result<Self, sark::Refusal> {
        crate::Stream::take(request, ()).map(Self)
    }
}

impl Events {
    pub fn send<M, T: sark::Response<M>>(
        &mut self,
        data: T,
    ) -> impl dope_fiber::Op<Output = sark::Result<()>> {
        Send {
            events: self,
            data: Some(data),
            piece: piece::Piece::default(),
            kind: marker::PhantomData,
        }
    }
}

struct Send<'a, T, M> {
    events: &'a mut Events,
    data: Option<T>,
    piece: piece::Piece,
    kind: marker::PhantomData<fn(M)>,
}

impl<T, M> Unpin for Send<'_, T, M> {}

impl<M, T: sark::Response<M>> dope_fiber::Op for Send<'_, T, M> {
    type Output = sark::Result<()>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<sark::Result<()>> {
        let this = self.get_mut();
        let stream = &mut this.events.0;
        if !stream.is_open {
            stream.open(&MEDIA, &Fresh);
            turn.io.write();
            return task::Poll::Pending;
        }
        if let Some(data) = this.data.take() {
            let (data, _) = piece::Piece::write(data, (None, turn.seen))?;
            let place = (Some(&mut turn.io.space), turn.seen);
            (this.piece, _) = piece::Piece::write(Event(data), place)?;
        }
        this.piece.pour(turn).map(Ok)
    }
}

struct Event(piece::Piece);

impl reply::Body for Event {
    const MEDIA: &'static reply::Media = &MEDIA;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> sark::Result<()> {
        out.run(head);
        for line in self.0.text().split(|byte| *byte == b'\n') {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            for part in line.split(|byte| *byte == b'\r') {
                out.run((("data: ", part), "\n"));
            }
        }
        out.run("\n");
        Ok(())
    }
}

impl sark::Response for Event {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.write(self)
    }
}
