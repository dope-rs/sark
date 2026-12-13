pub(super) enum Lane {}

impl Lane {
    pub(super) fn first<const CLASS: u8, const WIDTH: usize>(bytes: &[u8; WIDTH]) -> Option<usize> {
        bytes.iter().position(super::is_stop::<CLASS>)
    }

    pub(super) fn group<const CLASS: u8>(group: &[[u8; 16]; 4]) -> Option<usize> {
        super::first(group.iter().map(Self::first::<CLASS, 16>))
    }

    pub(super) fn next<const CLASS: u8>(bytes: &[u8; 16], at: usize) -> Option<usize> {
        let start = at + 1;
        bytes[start..]
            .iter()
            .position(super::is_stop::<CLASS>)
            .map(|n| start + n)
    }
}
