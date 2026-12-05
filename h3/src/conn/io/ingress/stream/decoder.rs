use core::ops::ControlFlow;

use dope_quic::wire::stream::Id;
use sark_http::field::metadata::{
    block,
    section::{rules, state::decode::Final},
};

use crate::{
    conn::{
        self,
        io::{
            ingress::Parts,
            write::feedback::Feedback,
        },
    },
    qpack::{
        self,
        decoder::{fields::FieldOutput, inputs},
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
    required: &mut Option<qpack::Reference>,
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
        Form::Contiguous(input) => decode(parts, stream, input, required, kind, identity),
        Form::Segmented => decode(
            parts,
            stream,
            inputs::Segmented::new(source),
            required,
            kind,
            identity,
        ),
    }
}

fn decode<'source, P, A, H, C, I>(
    parts: &mut Parts<'_, '_, P, A, H>,
    stream: Id,
    input: I,
    required: &mut Option<qpack::Reference>,
    kind: block::Kind,
    identity: Option<&mut Identity>,
) -> Result<ControlFlow<Wait, Final<P, C>>, conn::Error>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
    C: block::Initial,
    I: inputs::Input<'source>,
{
    let plan = match parts
        .qpack
        .qpack_decoder
        .prepare(input, required)
        .map_err(conn::Error::Qpack)?
    {
        inputs::Prepared::Ready(plan) => plan,
        inputs::Prepared::Blocked(required) => {
            parts
                .qpack
                .blocked
                .block(stream, required)
                .map_err(conn::Error::Qpack)?;
            return Ok(ControlFlow::Break(Wait::Qpack));
        }
    };
    let feedback = match plan.requirement() {
        qpack::Requirement::Static => None,
        qpack::Requirement::Dynamic(required) => {
            match Feedback::new(&mut parts.qpack.feedback, &mut parts.queues.write_budget)
                .try_section(required, stream.get(), parts.session)
            {
                Ok(feedback) => Some(feedback),
                Err(conn::Error::Feedback(_)) => {
                    return Ok(ControlFlow::Break(Wait::Feedback));
                }
                Err(error) => return Err(error),
            }
        }
    };
    let decoder = &mut parts.qpack.qpack_decoder;
    let mut output = FieldOutput::<P, C>::try_new(
        &mut decoder.field_pool,
        &mut decoder.head_scratch,
        kind,
        parts.settings.local_settings.connect(),
        decoder.max_field_section_size,
        identity,
    )
    .map_err(conn::Error::Qpack)?;
    output
        .decode::<A, I>(
            plan,
            &mut decoder.name_scratch,
            &mut decoder.value_scratch,
            &decoder.encoder_stream,
        )
        .map_err(conn::Error::Qpack)?;
    let decoded = output.finish().map_err(conn::Error::Qpack)?;
    if let Some(feedback) = feedback {
        feedback.commit();
    }
    Ok(ControlFlow::Continue(decoded))
}
