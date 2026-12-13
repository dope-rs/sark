use crate::body::{self, AsciiU64, Intake, Seal, flow};
use crate::http::field::text;
use o3::buffer::segments;

pub trait Scalar: Seal + Sized {
    type State: AsMut<[AsciiU64]> + Copy + Default;
    type Value;
    const MODE: Intake;
    fn read(state: Self::State, len: usize) -> Self::Value;
    fn consume<I: Copy, R: Copy>(
        scan: &mut Self::State,
        source: Option<segments::raw::Data<'_, I, R>>,
    ) {
        if let (Intake::Scan, Some(source)) = (Self::MODE, source) {
            for bytes in &source {
                <Self as flow::Buffer<'_>>::scan(scan, bytes);
            }
        }
    }
}

impl Scalar for () {
    type State = [AsciiU64; 0];
    type Value = body::Len;
    const MODE: Intake = Intake::Discard;

    fn read(_: Self::State, len: usize) -> body::Len {
        body::Len(len)
    }
}

impl Scalar for AsciiU64 {
    type State = [AsciiU64; 1];
    type Value = Result<u64, text::IntError>;
    const MODE: Intake = Intake::Scan;

    fn read([scan]: Self::State, _: usize) -> Self::Value {
        scan.into()
    }
}
