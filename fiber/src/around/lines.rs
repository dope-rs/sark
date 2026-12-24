use crate::{around, run};
use o3::data::bytes::write;
use sark::reply;
use std::marker;

pub(super) struct Lines<S>(marker::PhantomData<fn(S)>);

impl<S: run::Server> Lines<S> {
    const TEXT: [write::Fixed<256>; 3] = [
        spell::<S>(reply::Wire::One),
        spell::<S>(reply::Wire::Two),
        spell::<S>(reply::Wire::Three),
    ];

    #[inline(always)]
    pub(super) fn on(wire: reply::Wire, id: Option<u64>) -> impl write::Phrase + Copy {
        let end = (wire == reply::Wire::One).then_some(b"\r\n");
        let text = const { &Self::TEXT };
        (&text[wire as usize], id.map(|id| (digits(id), end)))
    }

    pub(super) fn text(wire: reply::Wire, id: Option<u64>) -> Vec<u8> {
        use sark::reply::Sheet;
        let mut sheet = Sheet::default();
        sheet.run(Self::on(wire, id));
        sheet.into()
    }
}

fn digits(id: u64) -> [u8; 16] {
    let mut text = [0; 16];
    for (pair, byte) in text.as_chunks_mut().0.iter_mut().zip(id.to_be_bytes()) {
        use o3::proof::decimal::Printer;
        *pair = Printer::<u8>::hex(byte);
    }
    text
}

const fn spell<S: run::Server>(wire: reply::Wire) -> write::Fixed<256> {
    let mut text = write::Fixed::BLANK;
    if let Some(origin) = S::CORS {
        text = text.join(&wire.line::<160>("access-control-allow-origin", origin.0.as_bytes()));
    }
    if S::UNCACHED {
        text = text.join(&wire.line::<64>("cache-control", b"private, no-store"));
    }
    if <S::Access as around::Access<S::Log>>::ON {
        text = text.join(&wire.name::<32>("x-request-id"));
        if !matches!(wire, reply::Wire::One) {
            text = text.and(&[16]);
        }
    }
    text
}
