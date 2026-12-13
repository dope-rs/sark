use dope_quic::wire::varint;
use o3::buffer::{bytes::bounded::Value, storage::inline};

use crate::frame::{Prefix, TYPE_CANCEL_PUSH, TYPE_GOAWAY, TYPE_MAX_PUSH_ID};

#[repr(u8)]
pub(crate) enum Control {
    CancelPush = TYPE_CANCEL_PUSH.get() as u8,
    GoAway = TYPE_GOAWAY.get() as u8,
    MaxPushId = TYPE_MAX_PUSH_ID.get() as u8,
}

impl Control {
    pub(crate) fn pack(self, value: varint::VarInt) -> Prefix {
        const {
            assert!(TYPE_CANCEL_PUSH.encoded_len() == 1);
            assert!(TYPE_GOAWAY.encoded_len() == 1);
            assert!(TYPE_MAX_PUSH_ID.encoded_len() == 1);
        }
        let mut bytes = inline::Bytes::new();
        let header = [self as u8, value.encoded_len()];
        let (body, _) = inline::Fill::new(&mut bytes)
            .write::<2, { inline::CAPACITY - 2 }>(Value::from(&header));
        value.write(body);
        Prefix::Inline(bytes)
    }
}
