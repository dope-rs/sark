use sark_core::http::field::base64::{self, Encoded};

use crate::upgrade::KeyError;

const GUID: &[u8; 36] = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Key([u8; 24]);

impl Key {
    pub fn from_nonce(nonce: [u8; 16]) -> Self {
        let mut bytes = [b'='; 24];
        for (target, source) in bytes
            .as_chunks_mut::<4>()
            .0
            .iter_mut()
            .zip(nonce.as_chunks::<3>().0)
        {
            *target = base64::Encoder::quantum(*source);
        }
        let [a, b, _, _] = base64::Encoder::quantum([nonce[15], 0, 0]);
        bytes[20] = a;
        bytes[21] = b;
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 24] {
        &self.0
    }

    pub fn parse(value: &[u8]) -> Result<Self, KeyError> {
        let Ok(value) = <&[u8; 24]>::try_from(value) else {
            return Err(KeyError::Length {
                actual: value.len(),
            });
        };
        let len = Encoded::new(value).validate().map_err(KeyError::Base64)?;
        if len != 16 {
            return Err(KeyError::Decoded { actual: len });
        }
        Ok(Self(*value))
    }

    pub fn accept(&self) -> [u8; 28] {
        let digest = sha1_accept(&self.0);
        let mut accept = [b'='; 28];
        for (target, source) in accept
            .as_chunks_mut::<4>()
            .0
            .iter_mut()
            .zip(digest.as_chunks::<3>().0)
        {
            *target = base64::Encoder::quantum(*source);
        }
        let [a, b, c, _] = base64::Encoder::quantum([digest[18], digest[19], 0]);
        accept[24] = a;
        accept[25] = b;
        accept[26] = c;
        accept
    }
}

fn sha1_accept(key: &[u8; 24]) -> [u8; 20] {
    const LAST: [u32; 80] = {
        let mut words = [0; 80];
        words[15] = 60 * 8;
        expand(&mut words);
        words
    };
    let mut state = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let mut first = [0; 80];
    load(&mut first, key);
    load(&mut first[6..], GUID);
    first[15] = 1 << 31;
    expand(&mut first);
    compress(&mut state, &first);
    compress(&mut state, &LAST);

    let mut digest = [0; 20];
    for (chunk, value) in digest.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        chunk.copy_from_slice(&value.to_be_bytes());
    }
    digest
}

fn load(words: &mut [u32], bytes: &[u8]) {
    for (word, chunk) in words.iter_mut().zip(bytes.as_chunks::<4>().0) {
        *word = u32::from_be_bytes(*chunk);
    }
}

const fn expand(words: &mut [u32; 80]) {
    let mut index = 16;
    while index < words.len() {
        words[index] =
            (words[index - 3] ^ words[index - 8] ^ words[index - 14] ^ words[index - 16])
                .rotate_left(1);
        index += 1;
    }
}

const CHOOSE: u32 = 0x5A82_7999;
const MAJORITY: u32 = 0x8F1B_BCDC;

fn compress(state: &mut [u32; 5], words: &[u32; 80]) {
    let v = rounds::<CHOOSE>(*state, &words[..20]);
    let v = rounds::<0x6ED9_EBA1>(v, &words[20..40]);
    let v = rounds::<MAJORITY>(v, &words[40..60]);
    let v = rounds::<0xCA62_C1D6>(v, &words[60..]);
    for (sum, part) in state.iter_mut().zip(v) {
        *sum = sum.wrapping_add(part);
    }
}

fn rounds<const K: u32>(mut state: [u32; 5], words: &[u32]) -> [u32; 5] {
    for &word in words {
        let [a, b, c, d, e] = state;
        let mix = match K {
            CHOOSE => (b & c) | (!b & d),
            MAJORITY => (b & c) | (b & d) | (c & d),
            _ => b ^ c ^ d,
        };
        let next = a
            .rotate_left(5)
            .wrapping_add(mix)
            .wrapping_add(e)
            .wrapping_add(K)
            .wrapping_add(word);
        state = [next, a, b.rotate_left(30), c, d];
    }
    state
}
