use dope_manifold::io;
use sark::reply;
use std::{pin, task};

#[must_use = "a message that did not fit into the window goes on while this is awaited"]
pub struct Flush<'a>(sark::Result<Option<&'a sark::Link>>);

impl<'a> Flush<'a> {
    pub(super) const DONE: Self = Self(Ok(None));

    #[inline(always)]
    pub(super) fn new(
        link: &'a sark::Link,
        said: sark::Result<Option<reply::Owed>>,
        seen: &io::Seen<'_, '_>,
    ) -> Self {
        Self(match said {
            Ok(None) => Ok(None),
            Ok(Some(rest)) => match link.hold(rest, seen) {
                Ok(()) => Ok(Some(link)),
                Err(none) => Err(none.into()),
            },
            Err(why) => Err(why),
        })
    }

    #[cold]
    pub(super) fn fail(status: sark::Status) -> Self {
        Self(Err(status.into()))
    }
}

impl dope_fiber::Op for Flush<'_> {
    type Output = sark::Result<()>;

    #[inline(always)]
    fn here(&mut self) -> Option<Self::Output> {
        matches!(self.0, Ok(None)).then_some(Ok(()))
    }

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use sark::Way;
        let said = &mut self.get_mut().0;
        if let Ok(Some(link)) = said
            && link.way() == Way::Busy
        {
            turn.io.write();
            return task::Poll::Pending;
        }
        use std::mem::replace;
        task::Poll::Ready(replace(said, Ok(None)).map(|_link| ()))
    }
}
