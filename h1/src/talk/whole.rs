use dope::{queue, timer};
use dope_manifold::io;
use sark::{head, request};
use std::rc;

/// what has come of a body in this turn, and what it came with
type Near<'t, 'i> = (&'i [u8], &'t io::Input<'i>);

/// a request whose body has come after its head, and how long that took
struct Late<'t, 's, 'w, 'd, A: sark::App<'d>, T> {
    site: &'t mut crate::Site<'s, 's, 'd, A, T>,
    space: &'t mut queue::Space<'w>,
    kept: &'t rc::Rc<head::Kept>,
    after: crate::After,
    age: timer::Span,
}

/// the same for a page that holds what it asked: the body may lie in its window whole
struct Whole<'t, 's, 'w, 'i, 'd, A: sark::App<'d>, T> {
    site: &'t mut crate::Site<'s, 's, 'd, A, T>,
    space: &'t mut queue::Space<'w>,
    kept: &'t mut rc::Rc<head::Kept>,
    near: Near<'t, 'i>,
    after: crate::After,
    age: timer::Span,
}

/// lays what has come behind what is kept
pub(crate) fn add(
    kept: &mut rc::Rc<head::Kept>,
    (near, input): Near<'_, '_>,
    seen: &io::Seen<'_, '_>,
) -> Result<(), sark::Refusal> {
    if near.is_empty() {
        return Ok(());
    }
    head::Kept::push(kept, (seen, input), near)
}

/// calls the page whose body has come
pub(crate) fn call<'s, 'd, A: sark::App<'d>, T: io::Pace>(
    site: &mut crate::Site<'s, 's, 'd, A, T>,
    space: &mut queue::Space<'_>,
    near: Near<'_, '_>,
) -> crate::Went {
    use crate::State;
    let (state, _) = site.own.lend().keep();
    let Some(State::Comes(after, mut kept, held, since)) = state.take() else {
        return crate::Went::Over;
    };
    let age = site.seen.now.since(since);
    let went = if let Some(held) = held {
        let whole = Whole {
            site: &mut *site,
            space,
            kept: &mut kept,
            near,
            after,
            age,
        };
        A::whole(held, whole)
    } else if let Err(refusal) = add(&mut kept, near, site.seen) {
        site.stop(space, refusal).0
    } else {
        let late = Late {
            site: &mut *site,
            space,
            kept: &kept,
            after,
            age,
        };
        A::route(kept.head().verb, kept.found(), late)
    };
    site.host.spare.give(kept);
    went
}

impl<'d, A: sark::App<'d>, T: io::Pace> sark::Visit<'d, A> for Late<'_, '_, '_, 'd, A, T> {
    type Out = crate::Went;

    fn page<P: sark::Page<'d, A>>(self, page: P) -> crate::Went {
        if const { !P::SHAPE.is_whole() } {
            return self.miss(sark::Refusal::Bad);
        }
        let head = self.kept.head();
        let link = self.site.link::<P>();
        let asks = head.read::<P::Asks<'_>>();
        let body = request::Body::from(self.kept).after(self.age);
        let mut req = request::Request::new(&head, body, self.site.peer);
        req.link = link.as_ref();
        self.site.again(self.space, page, (&req, asks), self.after)
    }

    fn miss(self, refusal: sark::Refusal) -> crate::Went {
        self.site.refuse(self.space, refusal, self.after)
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> sark::Again<'d, A> for Whole<'_, '_, '_, '_, 'd, A, T> {
    type Out = crate::Went;

    fn page<P: sark::Page<'d, A>>(self, page: P, held: P::Held) -> crate::Went {
        use sark::head::{Fields as _, Head};
        let Self {
            site,
            space,
            kept,
            near,
            after,
            age,
        } = self;
        // it lies in its window for as long as its page looks at it
        let is_lent = const { !P::WAITS && !P::ECHOES } && kept.body().is_empty();
        let body = if is_lent {
            request::Body::new(near.0)
        } else {
            if let Err(refusal) = add(kept, near, site.seen) {
                return site.stop(space, refusal).0;
            }
            (&*kept).into()
        };
        let link = site.link::<P>();
        let mut req = request::Request::new(&Head::NONE, body.after(age), site.peer);
        req.link = link.as_ref();
        site.again(space, page, (&req, P::Asks::give(held)), after)
    }
}
