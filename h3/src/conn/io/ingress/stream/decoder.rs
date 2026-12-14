use core::ops::ControlFlow;

use dope_quic::wire::stream::Id;
use sark_core::http::field::metadata::{
    block,
    section::{rules, state::decode::Final},
};

use crate::{
    conn::{
        self,
        io::{ingress::Parts, write::feedback::Feedback},
    },
    qpack::{
        decoder::{Error, inputs},
        identity::Identity,
    },
    sources::Form,
};

pub(super) enum Wait {
    Qpack,
    Feedback,
}

pub(super) fn section<P, A, H, C, S>(
    parts: &mut Parts<'_, '_, P, A, H>,
    stream: Id,
    source: &S,
    prefix: &mut Option<inputs::Prefix>,
    kind: block::Kind,
    identity: Option<&mut Identity>,
) -> Result<ControlFlow<Wait, Final<P, C>>, conn::Error>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
    C: block::Initial,
    S: crate::Source + ?Sized,
{
    match source.form() {
        Form::Contiguous(input) => decode(
            parts,
            stream,
            inputs::Slice::tracked(input),
            prefix,
            kind,
            identity,
        ),
        Form::Segmented => decode(parts, stream, source.cursor(), prefix, kind, identity),
    }
}

fn decode<P, A, H, C>(
    parts: &mut Parts<'_, '_, P, A, H>,
    stream: Id,
    mut input: impl inputs::Input,
    prefix: &mut Option<inputs::Prefix>,
    kind: block::Kind,
    identity: Option<&mut Identity>,
) -> Result<ControlFlow<Wait, Final<P, C>>, conn::Error>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
    C: block::Initial,
{
    let decoder = &mut parts.qpack.qpack_decoder;
    let access = match inputs::Prefix::prepare(&mut input, &decoder.encoder_stream, prefix) {
        Ok(access) => access,
        Err(Error::Blocked { required }) => {
            parts
                .qpack
                .blocked
                .block(stream, required)
                .map_err(conn::Error::Qpack)?;
            return Ok(ControlFlow::Break(Wait::Qpack));
        }
        Err(cause) => return Err(conn::Error::Qpack(cause)),
    };
    let connect = parts.settings.local_settings.connect();
    let Some(table) = access else {
        let decoded = decoder
            .fields
            .read_static::<P, A, C>(&mut input, kind, connect, identity)
            .map_err(conn::Error::Qpack)?;
        return Ok(ControlFlow::Continue(decoded));
    };
    let feedback = match Feedback::new(&mut parts.qpack.feedback, &mut parts.queues.write_budget)
        .try_section(table.required, stream.get(), parts.session)
    {
        Ok(feedback) => feedback,
        Err(conn::Error::Feedback(_)) => return Ok(ControlFlow::Break(Wait::Feedback)),
        Err(error) => return Err(error),
    };
    let decoded = decoder
        .fields
        .read::<P, A, C>(&mut input, &table, kind, connect, identity)
        .map_err(conn::Error::Qpack)?;
    feedback.commit();
    Ok(ControlFlow::Continue(decoded))
}
