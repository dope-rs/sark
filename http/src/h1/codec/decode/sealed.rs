use crate::{
    h1::{
        chunk::{self, trailer},
        codec::decode::{
            Parsed,
            chunks::{self, Conversion, Output},
            response::{self, Head},
        },
    },
    payload::response::headers::list::{self, List},
};
use o3::buffer::write::Sink as _;

pub(super) fn chunks<'field>(
    mut input: &[u8],
    max_body: usize,
) -> Result<Option<Output<'field>>, chunks::Error> {
    let mut framer = chunk::Framer::new();
    let mut body = Vec::new();
    loop {
        let event: chunk::Fragment = framer
            .advance(input, max_body, &chunk::Framing::DEFAULT, usize::MAX)
            .map_err(chunks::Error::Framing)?;
        match event {
            chunk::Fragment::More(_) | chunk::Fragment::Trailer(_) => return Ok(None),
            chunk::Fragment::Data {
                consumed, bytes, ..
            } => {
                // SAFETY: the framer admitted this prefix in the same input.
                input = unsafe { input.get_unchecked(consumed.get()..) };
                body.write_slice(bytes).map_err(chunks::Error::Allocation)?;
            }
            chunk::Fragment::Complete { bytes, .. } => {
                let mut trailers = List::new();
                for (field, (name, value)) in trailer::Fields::new(bytes).enumerate() {
                    trailers
                        .try_push(name, value)
                        .map_err(|cause| chunks::Error::Field(Conversion { field, cause }))?;
                }
                return Ok(Some(Output { body, trailers }));
            }
        }
    }
}

pub(super) fn read<'input, 'field>(
    decoder: &response::Decoder,
    buf: &'input [u8],
) -> Parsed<(Head<List<'field>>, &'input [u8]), list::Error> {
    let Some(head) = decoder.collect(buf)? else {
        return Ok(None);
    };
    // SAFETY: collect admitted this head's complete prefix in this exact input.
    let body = unsafe { buf.get_unchecked(head.header_len.get() as usize..) };
    Ok(Some((head, body)))
}
