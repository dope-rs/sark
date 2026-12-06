use sark_http::field::{self, base64::Encoder};

use crate::metadata::Metadata;

pub(crate) fn emit<'field, Out: field::Sink<'field>>(
    metadata: &'field Metadata,
    mut sink: Out,
) -> Result<Out, Out::Error> {
    use sark_http::field::raw::Admit as _;

    for entry in metadata.fields.iter() {
        sink = if entry.name.ends_with(b"-bin") {
            // SAFETY: push_entry admits a lowercase name before storing it.
            let name = unsafe { field::Lower::from_raw(entry.name) };
            sink.encoded_with(name, Encoder::new(entry.value), entry.indexing)?
        } else {
            // SAFETY: push_entry also admits visible ASCII for every nonbinary value.
            sink.entry(unsafe { field::Entry::from_raw(entry) })?
        };
    }
    Ok(sink)
}
