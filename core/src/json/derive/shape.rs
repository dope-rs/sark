use crate::json;
use o3::data::bytes::write;

/// an object made of fields that are lent for as long as the run they stand in
pub trait Shape<F, M> {
    const OPEN: &'static str;
    const LEAST: usize;
    fn field<P: write::Phrase>(
        fields: F,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<Self, F, M, P>;
}
