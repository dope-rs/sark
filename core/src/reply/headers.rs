use crate::reply;

/// fields of a head, or of the trailers behind a body
pub trait Headers {
    const NONE: bool = false;
    /// this one line and nothing else
    const LINE: Option<&'static reply::Line> = None;

    fn write(&self, lines: &mut reply::Lines<'_, '_>);
}

impl Headers for () {
    const NONE: bool = true;

    #[inline(always)]
    fn write(&self, _: &mut reply::Lines<'_, '_>) {}
}

impl<A: Headers, B: Headers> Headers for (A, B) {
    const NONE: bool = A::NONE && B::NONE;
    const LINE: Option<&'static reply::Line> = match (A::NONE, B::NONE) {
        (true, _) => B::LINE,
        (_, true) => A::LINE,
        _ => None,
    };

    #[inline(always)]
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        self.0.write(lines);
        self.1.write(lines);
    }
}
