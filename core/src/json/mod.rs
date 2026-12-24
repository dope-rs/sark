//! JSON read into types and written out of them, with no tree in between; a [`Document`] is for what has no type

mod decode;
pub mod derive;
mod doc;
mod encode;
mod error;
mod judged;
mod least;
mod nested;
mod number;
mod pairs;
mod read;
mod source;
mod tuple;
mod writer;
mod zone;

pub use decode::Decode;
pub use doc::{
    array::Array,
    document::Document,
    misfit::Misfit,
    value::{Fields, Items, Value},
};
pub use encode::Encode;
pub use error::Error;
pub use number::Number;
pub use pairs::Pairs;
pub use read::{list::List, object::Object, reader::Reader};
pub use writer::Writer;

/// the items of an iterator, written as a list
#[derive(Clone)]
pub struct Each<I>(pub I);
