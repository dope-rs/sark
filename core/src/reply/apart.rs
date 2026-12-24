use crate::reply;
use dope_manifold::io;
use o3::data::bytes::write::Phrase as _;

/// a body that does not fit behind its head goes out by itself, and what stands behind it after that
#[inline(never)]
pub(super) fn apart<P: reply::Plan, T: reply::Headers>(
    (plan, lead, seal): (P, reply::Lead, reply::Seal),
    mut sheet: reply::Sheet<'_>,
    trailers: &T,
    seen: &io::Seen<'_, '_>,
) -> reply::Sent {
    use crate::reply::Place;
    let at = seal.at - seal.gap;
    let has_body = seal.place != Place::None;
    let is_own = sheet.is_own() || at > P::LONG;
    let mut body = Vec::new();
    if has_body && is_own {
        body = sheet.into();
        sheet = body[..at].to_vec().into();
    } else if has_body {
        body = sheet.text()[seal.at..].to_vec();
    }
    sheet.cut(at);
    sheet = sheet.fit(P::LONG);
    let place = if has_body { Place::Far } else { Place::None };
    let gap = plan.gap(place, seal.size as u64);
    let blank = gap.size();
    let far = reply::Seal {
        gap: blank,
        at: at + blank,
        place,
        ..seal
    };
    sheet.run(gap);
    plan.seal(&mut sheet, lead, far);
    let head = sheet.size();
    if !has_body {
        return reply::Sent::done(sheet, (head, 0), seen);
    }
    let lines = if const { T::NONE } {
        None
    } else {
        tail(&plan, trailers)
    };
    if is_own {
        body.splice(..seal.at, Vec::from(sheet));
        return reply::Sent::hand(None, (Some(body.into()), head), lines, seen);
    }
    reply::Sent::both(sheet, (Some(body.into()), lines), seen)
}

#[cold]
#[inline(never)]
pub(super) fn tail(plan: &impl reply::Plan, trailers: &impl reply::Headers) -> Option<reply::Load> {
    let mut sheet = reply::Sheet::default();
    plan.after(&mut sheet, trailers);
    (sheet.size() != 0).then(|| Vec::from(sheet).into())
}
