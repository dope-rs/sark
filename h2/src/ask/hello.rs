/// so much of one answer may come before we have said more
pub(super) const WINDOW: u32 = 1 << 20;

const SIZE: usize = crate::Preface::TEXT.len() + 2 * crate::Frame::HEAD + 3 * 6 + 4;

/// what the side that asks says first: its preface, its settings, and a window for all streams together
pub(super) const HELLO: [u8; SIZE] = {
    use crate::{
        Settings,
        settings::{self, LIST, PUSH},
    };
    use sark::head::LIMIT;
    let rows = [(PUSH, 0), (settings::WINDOW, WINDOW), (LIST, LIMIT as u32)];
    let mut hello = [0; SIZE];
    let (text, frames) = hello.split_at_mut(crate::Preface::TEXT.len());
    text.copy_from_slice(crate::Preface::TEXT);
    Settings::hello(&rows, frames);
    hello
};
