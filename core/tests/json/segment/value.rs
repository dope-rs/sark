use std::{num::NonZero, ops::ControlFlow};

use crate::common::json::{
    decode::Strings,
    nested::Message,
    segment::{ARRAY, COPIED, DecoderExt as _, ESCAPED_ARRAY, ESCAPED_VALUE, MESSAGE},
};
use o3::buffer::{resident, storage::Shared};
use sark_core::json::segment::{Decode, Decoder};

const BUDGETS: &[usize] = &[1, 7, 8, 9];

fn pending<T: Decode>(decoder: &mut Decoder<'_, T>, charged: usize, budget: usize) {
    let budget = NonZero::new(budget).expect("budget");
    for _ in 0..(charged - 1) / budget {
        assert!(decoder.poll(budget, ControlFlow::Break(())).is_pending());
    }
}

#[test]
fn scoped_field_budget() {
    let bytes = MESSAGE.concat();
    for &budget in BUDGETS {
        let owner = Shared::<resident::State<'_>>::from(bytes.as_slice());
        let mut decoder = Decoder::<Message>::new([owner]).expect("decoder");
        pending(&mut decoder, bytes.len() + COPIED.len(), budget);
        let (_, value) = decoder.drive(NonZero::<usize>::MAX, 1).expect("field");
        assert_eq!(value.message.as_slice(), COPIED);
    }
}

#[test]
fn replay_budget() {
    let plain = ARRAY.concat();
    let full = NonZero::<usize>::MAX;
    for (bytes, chunk, budgets, expected) in [
        (plain.as_slice(), plain.len(), BUDGETS, COPIED),
        (ESCAPED_ARRAY, ESCAPED_ARRAY.len(), &[9], ESCAPED_VALUE),
        (ESCAPED_ARRAY, 3, &[1], ESCAPED_VALUE),
    ] {
        let start = br#"{"values":"#.len();
        let end = bytes.len() - 1;
        let parts = end.div_ceil(chunk) - start / chunk;
        let charged = 2 * (end - start) - 4 + parts;
        for &budget in budgets {
            let owners = bytes.chunks(chunk).map(Shared::<resident::State<'_>>::from);
            let mut decoder = Decoder::<Strings>::new(owners).expect("array decoder");
            assert!(decoder.poll(full, ControlFlow::Break(())).is_pending());
            pending(&mut decoder, charged, budget);
            assert!(decoder.poll(full, ControlFlow::Break(())).is_pending());
            let (_, value) = decoder.drive(full, 1).expect("replay");
            assert_eq!(value.values[0].as_slice(), expected);
        }
    }
}

#[test]
fn retains_array_view() {
    let bytes = ARRAY.concat();
    for budget in [NonZero::<usize>::MIN, NonZero::<usize>::MAX] {
        let owner = Shared::try_copy(&bytes).expect("owner");
        let expected = owner.as_ref().as_ptr().wrapping_add(ARRAY[0].len());
        let mut decoder = Decoder::<Strings>::new([owner]).expect("array decoder");
        let value = decoder.finish(budget).expect("array decode");
        assert_eq!(value.values[0].as_ptr(), expected);
        assert_eq!(value.values[0].as_slice(), COPIED);
    }
}
