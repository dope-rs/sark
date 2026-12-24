/// how much of a path is known at the first look
#[derive(Clone, Copy, Debug)]
pub enum Look {
    Read(u64),
    Text,
    Far,
}
