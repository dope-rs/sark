use crate::flow;
use dope_fiber::ask;
use dope_manifold::conn;
use sark::{head, request};
use std::task;

/// a body read as it comes, by one reader: a layer that takes the body leaves nothing for a page that reads it
pub struct Upload(());

impl<'a> head::Fields<'a> for Upload {
    type Slots = ();
    type Held = head::Own<()>;
}

impl<'a> request::Argument<'a> for Upload {
    const BODY: Option<request::Media> = Some(request::Media::Any);
    const READS: bool = true;

    fn take(_: &request::Request<'a>, (): ()) -> Result<Self, sark::Refusal> {
        Ok(Self(()))
    }
}

impl Upload {
    /// the whole body, for what `#[sark::routes]` writes before a page
    #[dope_fiber::body]
    pub async fn whole(
        most: usize,
        fiber: &mut dope_fiber::Frame,
    ) -> Result<conn::Kept, sark::Refusal> {
        use crate::flow::whole::Whole;
        match Whole::new(&mut Self(()), most).await {
            Ok(Some(body)) => Ok(body),
            Ok(None) => Err(sark::Refusal::Large),
            Err(_error) => Err(sark::Refusal::Bad),
        }
    }

    pub fn chunk(&mut self) -> ask::Asked<flow::Chunk<'_, Self>> {
        flow::Chunk(self).into()
    }
}

impl flow::Chunks for Upload {
    fn count(&mut self, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<sark::Result<usize>> {
        let count = turn.io.input.bytes().len();
        if count == 0 && !turn.io.ended {
            turn.io.read();
            return task::Poll::Pending;
        }
        task::Poll::Ready(Ok(count))
    }
}
