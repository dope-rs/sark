use crate::page;
use dope_fiber::{
    file::{self, pipe},
    place,
};
use dope_manifold::log;
use sark::{files, reply};
use std::{pin, task};

const NAME: &str = "a file on its way";

/// the file of an answer: opened before a word is said, then on its way
pub struct Pump(State);

enum State {
    Opens(pin::Pin<Box<place::Cell<'static, Opens, { <Opens as place::Make>::SIZE }>>>),
    Goes(
        pin::Pin<Box<place::Cell<'static, Goes, { <Goes as place::Make>::SIZE }>>>,
        u64,
    ),
}

/// opens what an answer waits for
struct Opens;

impl place::Make for Opens {
    type Input = (file::Disk, files::Later);
    type Output<'l>
        = sark::Result<files::Later>
    where
        Self: 'l;

    async fn make<'l>(
        (disk, later): Self::Input,
        fiber: &'l mut dope_fiber::Frame,
    ) -> sark::Result<files::Later>
    where
        Self: 'l,
    {
        use crate::files::folder::missing;
        use dope_fiber::{Await as _, file::Dir};
        let far = later.far().ok_or(sark::Status::NOT_FOUND)?;
        let own = far.root.clone();
        let site = Dir { disk, own };
        let file = site.follow(far.path.lend()).wait(fiber).await;
        later.open(file.map_err(missing)?.own)
    }
}

/// a part of a file, into the connection that has asked for it
struct Goes;

impl place::Make for Goes {
    type Input = pipe::Come;
    type Output<'l>
        = Result<u64, pipe::Cut>
    where
        Self: 'l;

    async fn make<'l>(
        mut file: pipe::Come,
        fiber: &'l mut dope_fiber::Frame,
    ) -> Result<u64, pipe::Cut>
    where
        Self: 'l,
    {
        use dope_fiber::{Await as _, file::pipe::Out};
        let (mut out, mut count) = (Out::here(), 0);
        while let Some(bytes) = file.read().wait(fiber).await? {
            count += bytes.len() as u64;
            out.send(bytes).wait(fiber).await?;
        }
        Ok(count)
    }
}

struct Here;

impl place::Show<Opens> for Here {
    type Out = sark::Result<files::Later>;

    fn show<'l>(self, later: Self::Out, _: &mut dope_fiber::Turn<'_>) -> Self::Out
    where
        Opens: 'l,
    {
        later
    }
}

impl place::Show<Goes> for Here {
    type Out = Result<u64, pipe::Cut>;

    fn show<'l>(self, count: Self::Out, _: &mut dope_fiber::Turn<'_>) -> Self::Out
    where
        Goes: 'l,
    {
        count
    }
}

impl Pump {
    pub(super) fn new(disk: file::Disk, rest: &files::Rest) -> Self {
        use dope_fiber::file::File;
        let own = rest.file.clone();
        let mut cell = Box::pin(place::Cell::default());
        let file = File { disk, own };
        cell.as_mut().begin(file.come(rest.range.clone()));
        Self(State::Goes(cell, rest.size()))
    }

    pub(super) fn open(disk: file::Disk, later: files::Later) -> Self {
        let mut cell = Box::pin(place::Cell::default());
        cell.as_mut().begin((disk, later));
        Self(State::Opens(cell))
    }

    pub fn poll<L: log::Log, E: page::Ends>(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
        ends: E,
    ) -> task::Poll<reply::Sent> {
        use std::task::ready;
        let (sent, whole) = match &mut self.0 {
            State::Opens(cell) => {
                let later = ready!(cell.as_mut().poll(turn, Here));
                return task::Poll::Ready(ends.say(later, turn).told::<L>(NAME));
            }
            State::Goes(cell, whole) => (ready!(cell.as_mut().poll(turn, Here)), *whole),
        };
        let error = match sent {
            Ok(size) if size == whole => {
                return task::Poll::Ready(ends.over(reply::Sent::Near(0)));
            }
            Ok(_) => {
                sark::Status::INTERNAL_SERVER_ERROR.cause("a file became shorter while it was sent")
            }
            Err(cut) => cut.into(),
        };
        let sent = reply::Sent::lost(Some(error)).told::<L>(NAME);
        task::Poll::Ready(ends.over(sent))
    }
}
