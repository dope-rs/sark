use std::convert::Infallible;

use miniz_oxide::deflate;
use o3::buffer::{storage, write};
use sark_core::http::payload::compress::inflate::{self, Checked, Failure, Plan};

use crate::common::http::response::crc32::Crc as _;

pub const HEADER_LEN: usize = 10 + 5 + b"fixture.bin\0segmented\0".len();
pub const BACKREF: &[u8] = &[0x03, 0x02, 0x00];
pub const EMPTY_LARGE_HINT: (&[u8], usize) = (
    &[
        0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff, 3, 0, 0, 0, 0, 0, 0, 0, 0x10, 0,
    ],
    1024 * 1024,
);

pub trait Output: write::SpareExt {
    fn initialized(&mut self) -> write::raw::Spare<'_> {
        let mut out = self.spare();
        out.fill(0);
        out
    }
}

impl Output for storage::Owned<()> {}

pub trait Encode {
    fn gzip(&self) -> Vec<u8>;
    fn wrap(&self, checksum: bool) -> Vec<u8>;
}

impl Encode for [u8] {
    fn gzip(&self) -> Vec<u8> {
        let mut bytes = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff];
        bytes.extend_from_slice(&deflate::compress_to_vec(self, 3));
        bytes.extend_from_slice(&self.crc32().to_le_bytes());
        bytes.extend_from_slice(&(self.len() as u32).to_le_bytes());
        bytes
    }

    fn wrap(&self, checksum: bool) -> Vec<u8> {
        let mut wrapped = Vec::with_capacity(self.len() + HEADER_LEN);
        wrapped.extend_from_slice(&self[..3]);
        wrapped.push(0x04 | 0x08 | 0x10 | if checksum { 0x02 } else { 0 });
        wrapped.extend_from_slice(&self[4..10]);
        wrapped.extend_from_slice(&[3, 0, b'x', b't', b'r']);
        wrapped.extend_from_slice(b"fixture.bin\0segmented\0");
        if checksum {
            let check = wrapped.crc32() as u16;
            wrapped.extend_from_slice(&check.to_le_bytes());
        }
        wrapped.extend_from_slice(&self[10..]);
        wrapped
    }
}

pub trait Segments<'a>: Iterator<Item = &'a [u8]> + Sized {
    fn plan(self, hint: usize) -> Result<Plan<'a, Self>, Failure> {
        inflate::Gzip::default()
            .try_plan::<0, _, Infallible>(self, hint, &[])
            .map_err(Checked::into_work)
    }
}

impl<'a, I: Iterator<Item = &'a [u8]>> Segments<'a> for I {}
