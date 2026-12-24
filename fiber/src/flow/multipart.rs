use crate::flow;
use dope_manifold::conn;
use sark::{
    head,
    request::{self, multipart},
};
use std::{pin, task};

/// a form that is read part by part
pub struct Multipart {
    pub(super) form: multipart::Multipart,
    /// for the last part that was read whole, which its page may still have
    pub(super) loan: Option<conn::Loan>,
}

impl<'a> head::Fields<'a> for Multipart {
    const NAMES: head::List = head::List::of(&["content-type"]);

    type Slots = head::Slot<multipart::Multipart>;
    type Held = head::Reads;

    fn file(slot: &mut Self::Slots, _: usize, text: request::Text<'a>) {
        slot.put(multipart::Multipart::new(text.raw()).ok_or(request::Invalid::Type));
    }
}

impl<'a> request::Argument<'a> for Multipart {
    const BODY: Option<request::Media> = Some(request::Media::Any);
    const FLOWS: bool = true;

    fn take(_: &request::Request<'a>, slot: Self::Slots) -> Result<Self, sark::Refusal> {
        match slot {
            head::Slot::Good(form) => Ok(Self { form, loan: None }),
            head::Slot::Wrong(request::Invalid::Twice) => Err(sark::Refusal::Bad),
            _ => Err(sark::Refusal::Media),
        }
    }
}

impl Multipart {
    pub fn next_field(
        &mut self,
    ) -> impl dope_fiber::Op<Output = sark::Result<Option<crate::Field<'_>>>> {
        self.loan = None;
        Ask(Some(self))
    }
}

fn wait<T>(turn: &mut dope_fiber::Turn<'_>) -> task::Poll<sark::Result<T>> {
    if turn.io.ended {
        let error = sark::error!(400, "the form breaks off");
        return task::Poll::Ready(Err(error));
    }
    turn.io.read();
    task::Poll::Pending
}

struct Ask<'a>(Option<&'a mut Multipart>);

impl<'a> dope_fiber::Op for Ask<'a> {
    type Output = sark::Result<Option<crate::Field<'a>>>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        while let Some(form) = self.0.as_mut() {
            use sark::{Status, request::multipart::Next};
            let next = form.form.next(turn.io.input.bytes());
            let size = match next.map_err(|cause| Status::BAD_REQUEST.cause(cause))? {
                Next::More => return wait(turn),
                Next::End => break,
                Next::Pass(size) => size,
                Next::Part(part, size) => {
                    turn.io.input.take(size);
                    let field = self.0.take().map(|form| crate::Field { form, part });
                    return task::Poll::Ready(Ok(field));
                }
            };
            turn.io.input.take(size);
        }
        task::Poll::Ready(Ok(None))
    }
}

impl flow::Chunks for multipart::Multipart {
    fn count(&mut self, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<sark::Result<usize>> {
        use sark::request::multipart::Piece;
        match self.piece(turn.io.input.bytes()) {
            Piece::More => wait(turn),
            Piece::Bytes(size) => task::Poll::Ready(Ok(size)),
            Piece::End(size) => {
                turn.io.input.take(size);
                task::Poll::Ready(Ok(0))
            }
        }
    }
}
