use crate::reply;
use o3::data::bytes::write;

/// how the bytes of an answer are spelled on its wire
pub trait Plan: Sized {
    const WIRE: reply::Wire;
    const EXACT: bool = false;
    /// does it say in front of a head how long that is
    const FRAMES: bool = false;
    /// is that front laid line by line, or is it one phrase
    const LINES: bool = false;
    const LONG: usize = usize::MAX;

    /// what stands in front of a head that is so long as far as anybody knows
    #[inline(always)]
    fn begin(&self, _: usize) -> impl write::Phrase + use<Self> {
        ""
    }

    #[inline(always)]
    fn front(&self, _: reply::Lead) -> impl write::Phrase + use<Self> {
        ""
    }

    fn lines(&self, _: &mut reply::Sheet<'_>, _: reply::Lead) {}

    /// between a head and a body, which is so long as far as anybody knows
    fn gap(&self, place: reply::Place, size: u64) -> impl write::Phrase + use<Self>;

    /// says how long the head on this sheet is, before its body is laid; where the front of it ends now
    #[inline(always)]
    fn frame(&self, _: &mut reply::Sheet<'_>, _: (reply::Place, u64), front: usize) -> usize {
        front
    }

    /// the front of an answer, and behind its body nothing or this one line
    #[inline(always)]
    fn usual<'s>(
        &self,
        _: reply::Lead,
        _: Option<&'static reply::Line>,
        _: &'s mut [reply::Few; 3],
    ) -> Option<(
        impl write::Phrase + use<'s, Self>,
        impl write::Phrase + use<'s, Self>,
    )> {
        None::<(&'static str, &'static str)>
    }

    /// the size of a body that the wire itself sends behind the head, because it has it
    fn echo(&self, _: &[u8]) -> Option<u64> {
        None
    }

    /// puts in what nobody knew when that front was laid, and says where the body begins now
    fn close(&self, _: &mut reply::Sheet<'_>, _: reply::Lead, at: usize) -> usize {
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
