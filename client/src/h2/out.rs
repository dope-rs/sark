/// the place of one request over HTTP/2
pub struct Out<'a> {
    pub(super) block: sark_h2::Block<'a>,
    pub(super) base: &'a sark_h2::Base,
}
