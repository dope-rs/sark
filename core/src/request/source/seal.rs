use o3::buffer::storage;

use crate::http::field::metadata::{packed, section::storage::Bytes};

pub trait Seal {}

impl Seal for &[u8] {}
impl<const N: usize> Seal for &[u8; N] {}
impl Seal for storage::Shared {}
impl Seal for Bytes {}
impl<S: AsRef<[u8]>, const PREFIX: usize> Seal for packed::Decoded<S, PREFIX> {}
