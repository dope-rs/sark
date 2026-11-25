use crate::client::receive;

pub(in crate::client) trait Policy {
    fn complete(&self, index: receive::Index);
}

impl Policy for () {
    fn complete(&self, _: receive::Index) {}
}
