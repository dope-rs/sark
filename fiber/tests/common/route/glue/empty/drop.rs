use std::ops::Drop;

use crate::common::route::glue::empty::{DROPS, HeadTaskBuilder, Tracked};

impl<B> Drop for Tracked<'_, B> {
    fn drop(&mut self) {
        DROPS.set(DROPS.get() + 1);
    }
}

impl Drop for HeadTaskBuilder<'_> {
    fn drop(&mut self) {
        DROPS.set(DROPS.get() + 1);
    }
}
