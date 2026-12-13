use o3::buffer::storage::Shared;
use sark_core::json::{Text, Token, writing::Members};

use crate::common::json::nested::Rating;

#[derive(Clone, Copy)]
#[sark_core::json(encode)]
pub struct Price {
    pub price: u64,
    pub quantity: u64,
}

#[sark_core::json(encode)]
pub struct Item<'a> {
    pub id: u64,
    pub name: &'a [u8],
    pub category: &'a [u8],
    #[field(flatten)]
    pub price: Price,
    pub active: bool,
    #[field(seq)]
    pub tags: Vec<&'a [u8]>,
    #[field(nested)]
    pub rating: Rating,
    pub total: u64,
}

impl<'a> Item<'a> {
    pub fn new(name: &'a str, category: &'a str) -> Self {
        Self {
            id: 7,
            name: Text::from(name),
            category: Text::from(category),
            price: Price {
                price: 3,
                quantity: 4,
            },
            active: true,
            tags: vec![Text::from("x"), Text::from("y")],
            rating: Rating { score: 5, count: 6 },
            total: 12,
        }
    }
}

#[sark_core::json(encode)]
pub struct Offer<'a> {
    #[field(flatten)]
    pub price: Price,
    pub name: &'a [u8],
    #[field(flatten)]
    pub rating: Rating,
}

#[sark_core::json(encode)]
pub struct Envelope<'a> {
    #[field(flatten)]
    pub offer: Offer<'a>,
}

#[sark_core::json(encode)]
pub struct Generic<const r#__FIRST: usize, const __W: usize = 0, const __SIZE: usize = 0> {
    #[field(flatten)]
    pub price: Price,
    pub token: Token<r#__FIRST>,
}

#[sark_core::json(encode)]
pub struct Joined<T: Members> {
    pub id: u64,
    #[field(flatten)]
    pub fields: T,
}

#[sark_core::json]
pub struct OwnedItem {
    pub name: Shared,
    #[field(seq)]
    pub tags: Vec<Shared>,
}

#[sark_core::json(encode)]
pub struct ItemView<'a> {
    #[field(flatten)]
    pub item: &'a OwnedItem,
    pub total: u64,
}

pub const OWNED_ITEM: &[u8] = br#"{"name":"A\"B","tags":["x","y"]}"#;
pub const ITEM_VIEW: &[u8] = br#"{"name":"A\"B","tags":["x","y"],"total":12}"#;
