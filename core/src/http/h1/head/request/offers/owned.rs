use o3::buffer::storage;

use crate::http::h1::{
    head::request::offers::{Source, View},
    switch,
};

pub struct Owned {
    pub(super) bytes: storage::Exact,
}

impl Owned {
    pub fn select(&self, selected: &[u8]) -> Result<switch::Selection, switch::UpgradeError> {
        switch::Selection::from_offers(View::from(Source::Compact(self.bytes.as_ref())), selected)
    }
}

const _: () = assert!(size_of::<Owned>() == size_of::<storage::Exact>());
