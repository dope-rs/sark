use crate::talk;
use dope::timer;
use dope_manifold::io;
use sark::reply;

/// one poll of an upgraded connection, or nothing when its state says what follows
pub(crate) fn turn<'d, A, I>(
    state: &mut Option<crate::State<A::Held>>,
    host: &mut sark::Host<A::Host>,
    work: &mut A::Work,
    io: &mut I,
) -> Option<sark::Pause>
where
    A: sark::App<'d>,
    I: io::Io<'d, Peer = (), Load = reply::Load>,
{
    use sark::Way;
    use std::ops::ControlFlow;
    let Some(crate::State::Pipe(after, link)) = &*state else {
        return None;
    };
    let sark::Host { app, ink, .. } = host;
    let mut pen = after.pen(ink);
    pen.carrier.link = Some(link);
    match A::flow(app, work, io, pen) {
        ControlFlow::Break(pause) if link.way() == Way::Open => Some(patient(pause)),
        ControlFlow::Break(pause) => rest(link, pause, io),
        ControlFlow::Continue(sent) => {
            use std::mem::replace;
            let next = over(after, link, sent).map(crate::State::Owes);
            if let Some(crate::State::Pipe(_, link)) = replace(state, next) {
                host.links.give(link);
            }
            None
        }
    }
}

const fn patient(pause: sark::Pause) -> sark::Pause {
    if !pause.due.is_none() || matches!(pause.step, dope_manifold::io::Step::Again(_)) {
        return pause;
    }
    sark::Pause {
        due: timer::Due::LAST,
        ..pause
    }
}

#[cold]
fn rest<'d, I: io::Io<'d, Peer = (), Load = reply::Load>>(
    link: &sark::Link,
    pause: sark::Pause,
    io: &mut I,
) -> Option<sark::Pause> {
    let Some(mut rest) = link.rest() else {
        return Some(pause);
    };
    if let Err(stall) = io.carry((), &mut rest) {
        link.keep(rest);
        return Some(sark::Pause {
            step: dope_manifold::io::Step::Again(stall.why()),
            due: timer::Due::NONE,
        });
    }
    link.rest();
    None
}

#[cold]
fn over(after: &crate::After, link: &sark::Link, sent: reply::Sent) -> Option<talk::Owed> {
    if !link.is_pipe() {
        return after.follow(sent);
    }
    let last = link.last(sent.is_lost());
    if !last.is_empty() {
        link.hold(reply::Load::Fixed(last));
    }
    Some(match link.rest() {
        Some(rest) => talk::Owed::Sends(rest, crate::After::LAST, None),
        None => talk::Owed::Close,
    })
}
