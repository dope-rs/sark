use crate::flow;
use sark::{head, reply, request};
use std::{marker, pin, rc, task};

const ROOM: usize = 512;

/// an answer written as it comes
pub struct Stream {
    link: rc::Rc<sark::Link>,
    pub(super) is_open: bool,
}

impl<'a> head::Fields<'a> for Stream {
    type Slots = ();
    type Held = head::Own<()>;
}

impl<'a> request::Argument<'a> for Stream {
    const FLOWS: bool = true;
    const WRITES: bool = true;

    fn take(request: &request::Request<'a>, (): ()) -> Result<Self, sark::Refusal> {
        let link = request.link.ok_or(sark::Refusal::Bad)?;
        Ok(Self {
            link: rc::Rc::clone(link),
            is_open: false,
        })
    }
}

impl Stream {
    pub fn send<M, T: sark::Response<M>>(
        &mut self,
        value: T,
    ) -> impl dope_fiber::Op<Output = sark::Result<()>> {
        Send {
            stream: self,
            value: Some(value),
            piece: flow::piece::Piece::default(),
            kind: marker::PhantomData,
        }
    }

    pub(super) fn open(&mut self, media: &'static reply::Media, headers: &impl reply::Headers) {
        self.link.open(media, headers);
        self.is_open = true;
    }
}

struct Send<'a, T, M> {
    stream: &'a mut Stream,
    value: Option<T>,
    piece: flow::piece::Piece,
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
        if !this.stream.is_open
            && let Some(value) = this.value.take()
        {
            let (piece, media) = flow::piece::Piece::write(value, (None, turn.seen))?;
            this.piece = piece;
            this.stream.open(media, &());
            turn.io.write();
            return task::Poll::Pending;
        }
        if let Some(value) = this.value.take() {
            use dope_manifold::io::Tide;
            let spare = turn.io.space.spare();
            let place = if spare >= ROOM {
                Some(&mut turn.io.space)
            } else if spare != 0 && turn.io.tide() == Tide::Clear {
                None
            } else {
                turn.io.full();
                this.value = Some(value);
                return task::Poll::Pending;
            };
            (this.piece, _) = flow::piece::Piece::write(value, (place, turn.seen))?;
        }
        this.piece.pour(turn).map(Ok)
    }
}
