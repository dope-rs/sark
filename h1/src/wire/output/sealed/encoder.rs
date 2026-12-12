use crate::wire::output::sealed::{Target, Written, compressed, head, written};
use crate::wire::output::{self, Error, Headers, copied, external};
use crate::wire::response::{
    Writer,
    framing::{self, Empty},
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::{egress::exec, setup},
        wire,
    },
    net::link::egress::data,
};
use o3::{base::num::bounded, buffer::resident::bound};
use sark_core::{life::response::Capture, manifold::task::response::StreamSlot};
use sark_http::payload::response::dispatch::route::PolicyOf;
use sark_http::{
    field,
    owner::evidence,
    payload::{
        compress::{self, Compression},
        response::{
            Body, Destination, Encode, Encoded, dispatch, encoded, headers::Application, status,
        },
    },
    request::Id,
};
use std::{ops::ControlFlow, ptr};

pub struct Encoder<'e, 'd, N, C: Compression, E, A, R: PolicyOf, const POLLED: bool> {
    pub native: N,
    pub date: Headers<'e, R>,
    pub gzip: Option<&'e mut C>,
    pub id: Option<Id<'d>>,
    pub capture: &'e mut E,
    pub stream: A,
}

impl<
    'e,
    'out,
    'turn,
    'a,
    'w,
    'd: 'a + 'w,
    ID,
    W,
    P,
    K,
    M,
    G,
    N: setup::Native<'d>,
    C,
    E,
    A,
    R,
    const POLLED: bool,
    const ROOM: usize,
> Encoder<'e, 'd, Target<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, ROOM>, C, E, A, R, POLLED>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    C: Compression,
    R: PolicyOf,
    E: Capture<dispatch::Sync>,
{
    pub(in crate::wire::output) fn omit(
        &mut self,
        code: status::Code,
        fields: &impl field::Source<Application>,
    ) -> Result<bool, Error> {
        let Some(frame) = Empty::omission(self.date.content(code)?) else {
            return Ok(false);
        };
        self.date.framed::<_, _, ()>(
            &mut Writer::exact(self.native.0.header()),
            code,
            fields,
            frame,
        )?;
        Ok(true)
    }

    pub(in crate::wire::output) fn resident<B, S, Key, Member, F>(
        mut self,
        status: status::Code,
        fields: &F,
        body: B,
    ) -> <Self as Destination<'e, 'd, S>>::Stored
    where
        B: Body<'d, ()>,
        A: StreamSlot<S, Owner = Option<(Key, Member)>>,
        F: field::Source<Application>,
    {
        let mut out = self.native.0.header();
        let error = 'write: {
            match self.gzip.as_deref_mut() {
                None => {
                    let raw = if B::INLINE { body.as_slice() } else { None };
                    let len = match raw {
                        Some(raw) => raw.len(),
                        None => body.len(),
                    };
                    let length = framing::Length::new(len as u64);
                    let (identity, target) = 'head: {
                        if let Some(raw) = raw
                            && let Some(group) = const { F::GROUP }
                            && self.date.response.coding().allows_plain()
                        {
                            // SAFETY: publication only advances over initialized bytes.
                            let (used, spare) = unsafe { out.spare_parts() };
                            // SAFETY: the renderer checks capacity before writing.
                            if let Some((width, inline)) = unsafe {
                                head::declared::<_, false, false, false>(
                                    &self.date,
                                    status,
                                    group.wire(),
                                    &length,
                                    len,
                                    spare,
                                )
                            } {
                                if !inline {
                                    *used += width;
                                }
                                break 'head (Ok(()), inline.then_some((used, spare, width, raw)));
                            }
                        }
                        let mut header = Writer::exact(out.reborrow());
                        let encoded = match self.date.framed::<_, _, bool>(
                            &mut header,
                            status,
                            fields,
                            length,
                        ) {
                            Ok(encoded) => encoded,
                            Err(error) => break 'write Error::Wire(error),
                        };
                        let target = if let Some(raw) = raw {
                            // SAFETY: the body is published only after copying into this suffix.
                            let (used, spare) = unsafe { out.spare_parts() };
                            (len <= spare.len()).then_some((used, spare, 0, raw))
                        } else {
                            None
                        };
                        (self.date.identity(encoded), target)
                    };
                    if let Some((used, spare, width, raw)) = target {
                        if let Err(error) = identity {
                            break 'write error;
                        }
                        // SAFETY: admission covers the initialized header and the disjoint body.
                        unsafe {
                            ptr::copy_nonoverlapping(
                                raw.as_ptr(),
                                spare.as_mut_ptr().add(width).cast(),
                                len,
                            )
                        };
                        *used += width + len;
                        copied::<POLLED>(self.capture, len, len, evidence::Cause::Inline);
                        return output::raw::Written::Inline;
                    }
                    let body = match body.try_prepare() {
                        Ok(body) => body,
                        Err(error) => break 'write Error::Owner(error),
                    };
                    if let Err(error) = identity {
                        break 'write error;
                    }
                    return B::store::<false, S, Self>(
                        body,
                        (self.native.0, self.capture),
                        self.id,
                    );
                }
                Some(gzip) => {
                    let mut out = Writer::exact(out);
                    let required = self.date.is_required();
                    let count = match self.date.fields::<usize, _>(&mut out, status, fields) {
                        Ok(count) => count,
                        Err(error) => break 'write Error::Wire(error),
                    };
                    let length = framing::Length::new(body.len() as u64);
                    let mut tail = match self.date.negotiated(&mut out, &length, count) {
                        Ok(tail) => tail,
                        Err(error) => break 'write error,
                    };
                    if count == 0 {
                        if let Some(raw) = body.as_slice() {
                            let read = raw.len();
                            match output::compress(gzip, raw, required) {
                                Err(error) => break 'write error,
                                Ok(Some(zipped)) => {
                                    if let Err(error) = self.date.compressed(
                                        &mut out,
                                        &framing::Length::bounded(zipped.wire_len()),
                                    ) {
                                        break 'write error;
                                    }
                                    let body =
                                        compressed::<POLLED>(&mut out, self.capture, zipped, read);
                                    return written(self.native.0, body);
                                }
                                Ok(None) => {
                                    let prepared = match body.try_inline(&mut tail.body()) {
                                        Ok(prepared) => prepared,
                                        Err(error) => break 'write Error::Owner(error),
                                    };
                                    tail.commit();
                                    return match prepared {
                                        ControlFlow::Break(written) => {
                                            copied::<POLLED>(
                                                self.capture,
                                                written,
                                                written,
                                                evidence::Cause::Inline,
                                            );
                                            output::raw::Written::Inline
                                        }
                                        ControlFlow::Continue(body) => B::store::<false, S, Self>(
                                            body,
                                            (self.native.0, self.capture),
                                            self.id,
                                        ),
                                    };
                                }
                            }
                        } else if required {
                            break 'write Error::Compression(compress::Error::Unavailable);
                        }
                    }
                    tail.commit();
                    let body = match body.try_prepare() {
                        Ok(body) => body,
                        Err(error) => break 'write Error::Owner(error),
                    };
                    return B::store::<true, S, Self>(body, (self.native.0, self.capture), self.id);
                }
            }
        };
        output::raw::Written::Rejected(error.into())
    }

    pub(super) fn write_exact<const EXACT: bool, I, H, B>(
        self,
        status: status::Code,
        fields: &H,
        body: B,
    ) -> Written<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, I>
    where
        H: field::Source<Application>,
        B: encoded::Source<EXACT>,
    {
        use encoded::raw::Prepared as _;

        let (len, body) = match body.try_prepare() {
            Ok(prepared) => prepared.into_parts(),
            Err(error) => {
                return output::raw::Written::Rejected(Error::Size(error.discard().into()).into());
            }
        };
        if const { B::MAX_LEN < 100 }
            && let Some(short) = bounded::raw::U32::from_usize(len)
        {
            return self.render_exact::<EXACT, true, I, H, B>(
                status,
                fields,
                framing::Length::short(short),
                len,
                body,
            );
        }
        self.render_exact::<EXACT, false, I, H, B>(
            status,
            fields,
            framing::Length::new(len as u64),
            len,
            body,
        )
    }

    fn render_exact<const EXACT: bool, const SHORT: bool, I, H, B>(
        mut self,
        status: status::Code,
        fields: &H,
        length: framing::Length<SHORT>,
        len: usize,
        body: impl Encode,
    ) -> Written<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, I>
    where
        H: field::Source<Application>,
        B: encoded::Source<EXACT>,
    {
        use o3::buffer::write::raw::Slice;

        let error = 'write: {
            let mut out = self.native.0.header();
            let stored = 'stored: {
                let mut gzip = self.gzip.as_deref_mut();
                if let Some(group) = const { if POLLED { None } else { H::GROUP } }
                    && self.date.response.coding().allows_plain()
                    && (const { !R::POLICY.is_required() && B::MAX_LEN < C::OPTIONAL_MIN }
                        || gzip.is_none()
                        || (const { !R::POLICY.is_required() } && len < C::OPTIONAL_MIN))
                {
                    gzip = None;
                    // SAFETY: only initialized bytes advance the original output.
                    let (used, spare) = unsafe { out.spare_parts() };
                    // SAFETY: the request owner admitted ROOM on this untouched output.
                    // The checked path handles declarations without a static bound in that room.
                    let rendered = unsafe {
                        if const { SHORT && head::can_fit_short::<R, H>(ROOM) } {
                            head::declared::<_, false, true, SHORT>(
                                &self.date,
                                status,
                                group.wire(),
                                &length,
                                len,
                                spare,
                            )
                        } else {
                            head::declared::<_, false, false, SHORT>(
                                &self.date,
                                status,
                                group.wire(),
                                &length,
                                len,
                                spare,
                            )
                        }
                    };
                    if let Some((width, inline)) = rendered {
                        if !inline {
                            *used += width;
                            break 'stored match external(width, len, body) {
                                Ok(body) => Some(body),
                                Err(error) => break 'write error,
                            };
                        }
                        // SAFETY: declared admitted the disjoint body in this same spare region.
                        let end = width + len;
                        let payload = unsafe { spare.get_unchecked_mut(width..end) };
                        if let Err(error) = Encoded::<true>.write(body, Slice::uninit(payload)) {
                            *used += width;
                            break 'write Error::Build(error);
                        }
                        *used += end;
                        break 'stored None;
                    }
                }
                let mut out = Writer::exact(out);
                let encoded = match gzip {
                    None => match self.date.framed(&mut out, status, fields, length) {
                        Ok(encoded) => encoded,
                        Err(error) => break 'write Error::Wire(error),
                    },
                    Some(gzip) => {
                        let count = match self.date.fields::<usize, _>(&mut out, status, fields) {
                            Ok(count) => count,
                            Err(error) => break 'write Error::Wire(error),
                        };
                        let base = out.written();
                        let mut tail = match self.date.negotiated(&mut out, &length, count) {
                            Ok(tail) => tail,
                            Err(error) => break 'write error,
                        };
                        if count == 0 {
                            let required = self.date.is_required();
                            let zipped = {
                                let mut suffix = tail.body();
                                // SAFETY: only a complete identity body advances the tail.
                                let (used, spare) = unsafe { suffix.spare_parts() };
                                if let Some(body_out) = spare.get_mut(..len) {
                                    let mut target = Slice::uninit(body_out);
                                    if let Err(error) =
                                        Encoded::<true>.write(body, target.reborrow())
                                    {
                                        break 'write Error::Build(error);
                                    }
                                    match output::compress(gzip, target.as_ref(), required) {
                                        Ok(None) => {
                                            *used += len;
                                            tail.commit();
                                            break 'stored None;
                                        }
                                        Ok(Some(zipped)) => zipped,
                                        Err(error) => break 'write error,
                                    }
                                } else {
                                    let head = base + *used;
                                    let body = match external(head, len, body) {
                                        Ok(body) => body,
                                        Err(error) => break 'write error,
                                    };
                                    match output::compress(gzip, body.as_ref(), required) {
                                        Ok(None) => {
                                            tail.commit();
                                            break 'stored Some(body);
                                        }
                                        Ok(Some(zipped)) => zipped,
                                        Err(error) => break 'write error,
                                    }
                                }
                            };
                            if let Err(error) = self
                                .date
                                .compressed(&mut out, &framing::Length::bounded(zipped.wire_len()))
                            {
                                break 'write error;
                            }
                            let body = compressed::<POLLED>(&mut out, self.capture, zipped, len);
                            return written(self.native.0, body);
                        }
                        tail.commit();
                        true
                    }
                };
                let stored = match Headers::<R>::body(&mut out, body, len) {
                    Ok(body) => body,
                    Err(error) => break 'write error,
                };
                if let Err(error) = self.date.identity(encoded) {
                    break 'write error;
                }
                stored
            };
            if stored.is_none() {
                copied::<POLLED>(self.capture, len, len, evidence::Cause::Inline);
            }
            return written(self.native.0, stored);
        };
        output::raw::Written::Rejected(error.into())
    }
}
