use sark::reply;

/// a request that stands in its window, and the body that follows it
pub struct Whole<'a> {
    pub verb: sark::Verb,
    pub load: Option<&'a reply::Load>,
    /// it asks for gzip, so whoever reads the answer undoes it
    pub gzip: bool,
}
