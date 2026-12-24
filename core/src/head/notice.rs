/// what a head says of what follows it: a body, or another protocol
#[derive(Clone, Copy, Debug, Default)]
pub struct Notice<'a> {
    pub media: Option<&'a [u8]>,
    pub length: Option<u64>,
    pub expect: bool,
    pub upgrade: Option<&'a [u8]>,
}
