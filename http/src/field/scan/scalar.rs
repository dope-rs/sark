#[derive(Clone, Copy)]
pub(super) struct Lane(Option<usize>);

impl Lane {
    pub(super) fn new<const CLASS: u8, const WIDTH: usize>(bytes: &[u8; WIDTH]) -> Self {
        Self(super::boundary::<CLASS>(bytes))
    }

    pub(super) fn group<const CLASS: u8>(group: &[[u8; 16]; 4]) -> Option<usize> {
        super::first(group.iter().map(Self::new::<CLASS, 16>))
    }

    pub(super) fn first<const WIDTH: usize>(self) -> Option<usize> {
        self.0
    }

    pub(super) fn next<const CLASS: u8>(bytes: &[u8; 16], at: usize) -> Option<usize> {
        let start = at + 1;
        super::boundary::<CLASS>(&bytes[start..]).map(|n| start + n)
    }
}
