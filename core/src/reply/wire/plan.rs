use crate::{head, reply};
use o3::data::bytes::write;

/// how the bytes of an answer are spelled on its wire
pub trait Plan: Sized {
    const WIRE: reply::Wire;
    const EXACT: bool = false;
    const LONG: usize = usize::MAX;

    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<Self>;

    fn gap(&self, place: reply::Place) -> impl write::Phrase + use<Self>;

    /// the front of an answer, and behind its body nothing or this one line
    #[inline(always)]
    fn usual(
        &self,
        _: (&'static reply::Media, Option<head::Coding>),
        _: Option<&'static reply::Line>,
    ) -> Option<(
        impl write::Phrase + use<Self>,
        impl write::Phrase + use<Self>,
    )> {
        None::<(&'static str, &'static str)>
    }

    /// the size of a body that the wire itself sends behind the head, because it has it
    fn echo(&self, _: &[u8]) -> Option<u64> {
        None
    }

    /// puts in what nobody knew when that front was compiled, and says where the body begins now
    fn close(&self, _: &mut reply::Sheet<'_>, at: usize) -> usize {
        at
    }

    #[inline(always)]
    fn whole(&self, _: &'static reply::Whole) -> Option<impl write::Phrase + use<Self>> {
        None::<&'static str>
    }

    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal);

    /// the trailers behind a body, on its own sheet
    fn trail(&self, _: &mut reply::Sheet<'_>, _: &impl reply::Headers) {}

    /// the trailers of a body that goes out by itself, on a sheet of their own
    fn after(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        self.trail(sheet, trailers);
    }

    #[inline(always)]
    fn most(&self) -> Option<usize> {
        None
    }

    /// has its head gone out before
    #[inline(always)]
    fn is_open(&self) -> bool {
        false
    }

    #[inline(always)]
    fn is_plain(&self) -> bool {
        true
    }

    #[inline(always)]
    fn plain(self) -> Self {
        self
    }
}
