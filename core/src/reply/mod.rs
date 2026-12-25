//! a `Response` writes through an `Out`, whose `Pen` has the wire's `Plan`, into a `Sheet`; `Sent` is what remains

mod apart;
mod body;
mod front;
mod headers;
mod load;
mod numbers;
mod out;
mod page;
mod pen;
mod response;
mod secret;
mod sent;
mod sheet;
mod value;
mod wire;

pub use body::{Body, phrase::Phrase, plain::Plain, text::Text, whole::Whole};
pub use headers::Headers;
pub use load::{
    Load, made::Made, more::More, opened::Opened, opening::Opening, owed::Owed, own::Own,
    part::Part, store::Store, then::Then,
};
pub use numbers::Numbers;
pub use out::Out;
pub(crate) use page::Page;
pub use pen::{
    Pen, along::Along, carrier::Carrier, ink::Ink, note::Note, offer::Offer, room::Room, way::Way,
};
pub use response::Response;
pub use secret::Secret;
pub use sent::Sent;
pub use sheet::Sheet;
pub use value::Value;
pub(crate) use wire::kind::Kind;
pub use wire::{
    Wire, few::Few, field::Field, lead::Lead, line::Line, lines::Lines, media::Media, place::Place,
    places::Places, plan::Plan, seal::Seal, size::Size,
};

pub static BLANK: Media = Media::new("");
pub static PLAIN: Media = Media::new("text/plain; charset=utf-8");
pub static HTML: Media = Media::new("text/html; charset=utf-8");
pub static JSON: Media = Media::new("application/json");
pub static BYTES: Media = Media::new("application/octet-stream");
