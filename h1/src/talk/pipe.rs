use crate::talk;
use dope_manifold::io;
use sark::reply;

/// one poll of an upgraded connection, or nothing when its state says what follows
pub(crate) fn turn<'w, 'd, A, O>(
    state: &mut Option<crate::State<A::Held>>,
    host: &mut sark::Host<A::Host>,
    work: &mut A::Work,
    wire: &mut io::Io<'w, 'd, O>,
) -> Option<sark::Pause>
where
    A: sark::App<'d>,
    O: io::Out<'w, reply::Load>,
{
    use sark::Way;
    use std::ops::ControlFlow;
    let Some(crate::State::Pipe(after, link)) = &*state else {
        return None;
    };
    let sark::Host { app, ink, .. } = host;
    let mut pen = after.pen(ink);
    pen.carrier.link = Some(link);
    match A::flow(app, work, wire, pen) {
        ControlFlow::Break(pause) if link.way() == Way::Open => Some(patient(pause)),
        ControlFlow::Break(pause) => rest(link, pause, &mut wire.out),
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
    use dope::timer::Due;
    use dope_manifold::io::Step;
    let is_full = matches!(pause.step, Step::Room | Step::Stuck | Step::Spent);
    if !pause.due.is_none() || is_full {
        return pause;
    }
    sark::Pause {
        due: Due::LAST,
        ..pause
    }
}

#[cold]
fn rest<'w, O: io::Out<'w, reply::Load>>(
    link: &sark::Link,
    pause: sark::Pause,
    out: &mut O,
) -> Option<sark::Pause> {
    use dope_manifold::io::Text;
    let Some(mut rest) = link.rest() else {
        return Some(pause);
    };
    if let Err(step) = out.send(Text::Load(&mut rest)) {
        link.keep(rest);
        return Some(step.into());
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
