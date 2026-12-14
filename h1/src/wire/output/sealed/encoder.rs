use crate::session::Admitted;
use crate::wire::output::sealed::{compressed, head, written};
use crate::wire::output::{self, Error, Grant, Headers, Written, copied, external};
use crate::wire::response::{
    self, Writer,
    framing::{self, Empty},
};
use dope::net::link::egress::data;
use o3::{base::num::bounded, buffer::write::Sink as _};
use sark_core::{
    http::{
        field,
        owner::evidence,
        payload::{
            compress::{self, Compression},
            response::{
                Body, Destination, Encode, Encoded,
                dispatch::{self, route::PolicyOf},
                encoded,
                headers::Application,
                status,
            },
        },
    },
    life::response::Capture,
    manifold::task::StreamSlot,
    request::Id,
};
use std::ops::ControlFlow;

pub struct Encoder<'e, 'd, N, C: Compression, E, A, R: PolicyOf, const POLLED: bool> {
    pub native: N,
    pub date: Headers<'e, R>,
    pub gzip: Option<&'e mut C>,
    pub id: Option<Id<'d>>,
    pub capture: &'e mut E,
    pub stream: A,
}

impl<'e, 'd, N, P, C, E, A, R, const POLLED: bool, const ROOM: usize>
    Encoder<'e, 'd, Admitted<N, ROOM>, C, E, A, R, POLLED>
where
    N: Grant<Body = crate::Content<'d, P>>,
    P: data::Payload<'d>,
    C: Compression,
    R: PolicyOf,
    E: Capture<dispatch::Sync>,
{
    pub(in crate::wire::output) fn omit(
        &mut self,
        code: status::Code,
        fields: &impl field::Source<Application>,
    ) -> Result<Option<usize>, Error> {
        let Some(frame) = Empty::omission(self.date.content(code)?) else {
            return Ok(None);
        };
        let mut out = Writer::exact(self.native.0.header());
        self.date
            .framed::<_, _, ()>(&mut out, code, fields, frame)?;
        Ok(Some(out.reborrow().len()))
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
                    let mut stage = out.stage();
                    let mut target = stage.body();
                    let identity = if raw.is_some()
                        && self.date.response.coding().allows_plain()
                        && head::grouped(&self.date, status, fields, &length.0, &[], &mut target)
                            .is_some()
                    {
                        Ok(())
                    } else {
                        let encoded = match self.date.framed::<_, _, bool>(
                            &mut Writer::exact(target.reborrow()),
                            status,
                            fields,
                            length,
                        ) {
                            Ok(encoded) => encoded,
                            Err(error) => {
                                stage.commit();
                                break 'write Error::Wire(error);
                            }
                        };
                        self.date.identity(encoded)
                    };
                    let inline = match (raw, identity) {
                        (Some(raw), Ok(())) => target.write_slice(raw).is_ok(),
                        (Some(_), Err(error)) if len <= target.remaining() => {
                            stage.commit();
                            break 'write error;
                        }
                        _ => false,
                    };
                    stage.commit();
                    if inline {
                        copied::<POLLED>(self.capture, len, len, evidence::Cause::Inline);
                        let end = out.len();
                        return Written::Inline(self.native.0, end);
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
                                    return written(out.reborrow().len(), self.native.0, body);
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
                                            let end = out.reborrow().len();
                                            Written::Inline(self.native.0, end)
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
        Written::Rejected(self.native.0, error.into())
    }

    pub(super) fn write_exact<const EXACT: bool, I, H, B>(
        self,
        status: status::Code,
        fields: &H,
        body: B,
    ) -> Written<'d, I, N>
    where
        H: field::Source<Application>,
        B: encoded::Source<EXACT>,
    {
        use encoded::Prepared as _;

        let (len, body) = match body.try_prepare() {
            Ok(prepared) => prepared.into_parts(),
            Err(error) => {
                return Written::Rejected(
                    self.native.0,
                    Error::Size(error.discard().into()).into(),
                );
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
    ) -> Written<'d, I, N>
    where
        H: field::Source<Application>,
        B: encoded::Source<EXACT>,
    {
        use o3::buffer::raw::Initializer as _;

        let error = 'write: {
            let mut out = self.native.0.header();
            let start = out.len();
            let stored = 'stored: {
                let accepted = 'head: {
                    if let Some(group) = const { if POLLED { None } else { H::GROUP } }
                        && self.date.response.coding().allows_plain()
                        && (const { !R::POLICY.is_required() && B::MAX_LEN < C::OPTIONAL_MIN }
                            || self.gzip.is_none()
                            || (const { !R::POLICY.is_required() } && len < C::OPTIONAL_MIN))
                    {
                        let fits = const { SHORT && head::can_fit_short::<R, H>(ROOM) };
                        let error = if fits
                            && let Some(init) = body.initializer()
                            && init.len() == len
                        {
                            match head::try_head(
                                &self.date,
                                status,
                                group.wire(),
                                &length.0,
                                &[],
                                init,
                                &mut out,
                            ) {
                                Ok(()) => break 'stored None,
                                Err(error) => error,
                            }
                        } else {
                            match head::try_head(
                                &self.date,
                                status,
                                group.wire(),
                                &length.0,
                                &[],
                                b"",
                                &mut out,
                            ) {
                                Ok(()) => break 'head true,
                                Err(error) => error,
                            }
                        };
                        if fits {
                            let (required, actual) = error.into_parts();
                            break 'write Error::Wire(response::Error::WriteCapacity {
                                required: required.get(),
                                actual,
                            });
                        }
                    } else if let Some(gzip) = self.gzip {
                        let mut out = Writer::exact(out.reborrow());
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
                                if let Ok(mut payload) = suffix.try_stage(len) {
                                    let mut target = payload.body();
                                    if let Err(error) =
                                        Encoded::<true>.write(body, target.reborrow())
                                    {
                                        break 'write Error::Build(error);
                                    }
                                    match output::compress(gzip, target.as_ref(), required) {
                                        Ok(None) => {
                                            payload.commit();
                                            tail.commit();
                                            break 'stored None;
                                        }
                                        Ok(Some(zipped)) => zipped,
                                        Err(error) => break 'write error,
                                    }
                                } else {
                                    let head = base + suffix.len();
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
                            return written(out.reborrow().len(), self.native.0, body);
                        }
                        tail.commit();
                        break 'head true;
                    }
                    let mut writer = Writer::exact(out.reborrow());
                    match self.date.framed(&mut writer, status, fields, length) {
                        Ok(encoded) => encoded,
                        Err(error) => break 'write Error::Wire(error),
                    }
                };
                let stored = if let Ok(mut payload) = out.try_stage(len) {
                    if let Err(error) = Encoded::<true>.write(body, payload.body()) {
                        break 'write Error::Build(error);
                    }
                    payload.commit();
                    None
                } else {
                    match external(out.len() - start, len, body) {
                        Ok(body) => Some(body),
                        Err(error) => break 'write error,
                    }
                };
                if let Err(error) = self.date.identity(accepted) {
                    break 'write error;
                }
                stored
            };
            if stored.is_none() {
                copied::<POLLED>(self.capture, len, len, evidence::Cause::Inline);
            }
            return written(out.len(), self.native.0, stored);
        };
        Written::Rejected(self.native.0, error.into())
    }
}
