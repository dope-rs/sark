use crate::talk;
use dope::timer;
use sark::head;
use std::rc;

/// where a message stands that waits
pub enum State<H> {
    /// its body comes, behind its head or for a page that has kept what it asks
    Comes(crate::After, rc::Rc<head::Kept>, Option<H>, timer::Tick),
    Runs(crate::After, Option<rc::Rc<head::Kept>>),
    Flows(Box<talk::Flow>),
    Pipe(crate::After, rc::Rc<sark::Link>),
    Left(sark::Gone),
    Owes(talk::Owed),
}
