use dope::{queue, timer};
use dope_manifold::io;
use sark::{head, request};
use std::rc;

/// a request whose body has come after its head, and how long that took
struct Late<'t, 's, 'w, 'd, A: sark::App<'d>, T> {
    site: &'t mut crate::Site<'s, 's, 'd, A, T>,
    space: &'t mut queue::Space<'w>,
    kept: &'t rc::Rc<head::Kept>,
    after: crate::After,
    age: timer::Span,
}

/// the same for a page that holds what it asked: `near` is a body that came at once, and lies there still
struct Whole<'t, 's, 'w, 'd, A: sark::App<'d>, T> {
    site: &'t mut crate::Site<'s, 's, 'd, A, T>,
    space: &'t mut queue::Space<'w>,
    kept: &'t mut rc::Rc<head::Kept>,
    near: Option<&'t [u8]>,
    after: crate::After,
    age: timer::Span,
}

/// calls the page whose body has come
pub(crate) fn call<'s, 'd, A: sark::App<'d>, T: io::Pace>(
    site: &mut crate::Site<'s, 's, 'd, A, T>,
    space: &mut queue::Space<'_>,
    near: Option<&[u8]>,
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
        let asks = head.read::<P::Asks<'_>>();
        let body = request::Body::from(self.kept).after(self.age);
        let req = request::Request::new(&head, body, self.site.peer);
        self.site.again(self.space, page, (&req, asks), self.after)
    }

    fn miss(self, refusal: sark::Refusal) -> crate::Went {
        self.site.refuse(self.space, refusal, self.after)
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> sark::Again<'d, A> for Whole<'_, '_, '_, 'd, A, T> {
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
        let is_lent = const { !P::WAITS && !P::ECHOES };
        let body = match near {
            Some(near) if is_lent && near.len() <= P::SHAPE.most => request::Body::new(near),
            Some(near) => match rc::Rc::make_mut(kept).push(near) {
                Ok(()) => (&*kept).into(),
                Err(refusal) => return site.stop(space, refusal).0,
            },
            None => (&*kept).into(),
        };
        let req = request::Request::new(&Head::NONE, body.after(age), site.peer);
        site.again(space, page, (&req, P::Asks::give(held)), after)
    }
}
