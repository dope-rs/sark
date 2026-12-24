use crate::{disk, page};
use dope_fiber::place;
use dope_manifold::log;
use sark::{files, reply};
use std::{pin, task};

const NAME: &str = "a file on its way";

/// the file of an answer: opened before a word is said, then on its way
pub struct Pump(State);

enum State {
    Opens(pin::Pin<Box<place::Cell<'static, Opens, { <Opens as place::Make>::SIZE }>>>),
    Goes(disk::Copying, u64),
}

/// opens what an answer waits for
struct Opens;

impl place::Make for Opens {
    type Input = (disk::Disk, files::Later);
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
        use dope_fiber::Await as _;
        let far = later.far().ok_or(sark::Status::NOT_FOUND)?;
        loop {
            use crate::files::folder::missing;
            use dope_fiber::file::Fault;
            use dope_sys::{file::Open, kernel::Error};
            let file = disk.open(&far.root, far.path.clone(), far.how);
            match file.wait(fiber).await {
                Ok(file) => return later.open(file),
                // a link that goes up while something is renamed somewhere
                Err(Fault::File(Open::Failed(Error::EAGAIN))) => {}
                Err(fault) => return Err(missing(fault)),
            }
        }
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

impl Pump {
    pub(super) fn new(disk: disk::Disk, rest: &files::Rest) -> Self {
        let copying = disk.copy(&rest.file, rest.range.clone());
        Self(State::Goes(copying, rest.size()))
    }

    pub(super) fn open(disk: disk::Disk, later: files::Later) -> Self {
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
        let (rest, whole) = match &mut self.0 {
            State::Opens(cell) => {
                let later = ready!(cell.as_mut().poll(turn, Here));
                return task::Poll::Ready(ends.say(later, turn).told::<L>(NAME));
            }
            State::Goes(rest, whole) => (rest, *whole),
        };
        use dope_fiber::Op as _;
        let error = match ready!(pin::Pin::new(rest).poll(turn)) {
            Ok(size) if size == whole => {
                return task::Poll::Ready(ends.over(reply::Sent::Near(0)));
            }
            Ok(_) => {
                sark::Status::INTERNAL_SERVER_ERROR.cause("a file became shorter while it was sent")
            }
            Err(fault) => fault.into(),
        };
        let sent = reply::Sent::lost(Some(error)).told::<L>(NAME);
        task::Poll::Ready(ends.over(sent))
    }
}
