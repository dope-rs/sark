use std::num::NonZero;

use o3::{alloc::Global, buffer::storage::Shared};
use sark_core::json::{Error, Text};

#[sark_core::json(ordered)]
pub struct Empty {}

#[sark_core::json(ordered)]
pub struct Message {
    pub message: Shared,
}

#[sark_core::json(ordered)]
pub struct World {
    pub id: u64,
    #[field(name = "randomNumber")]
    pub random_number: u64,
}

#[sark_core::json(ordered)]
pub struct Rating {
    pub score: u64,
    pub count: u64,
}

#[sark_core::json(ordered)]
pub struct Stock {
    pub price: u64,
    pub quantity: u64,
    pub active: bool,
}

#[sark_core::json(ordered)]
pub struct Item {
    pub id: u64,
    pub name: Shared,
    pub category: Shared,
    #[field(nested)]
    pub stock: Stock,
    #[field(seq)]
    pub tags: Vec<Shared>,
    #[field(nested)]
    pub rating: Rating,
    pub total: u64,
}

#[sark_core::json(ordered)]
pub struct Catalog {
    #[field(seq, nested)]
    pub items: Vec<Item>,
    pub count: u64,
}

#[sark_core::json]
pub struct Node {
    #[field(seq, nested)]
    pub children: Vec<Node>,
    #[field(raw)]
    pub extra: Option<Shared>,
}

impl Node {
    pub fn json(depth: NonZero<usize>, siblings: &str) -> String {
        const OPEN: &str = r#"{"children":["#;
        const CLOSE: &str = "]}";
        let depth = depth.get();
        let mut input = String::with_capacity(depth * (OPEN.len() + CLOSE.len()) + siblings.len());
        for _ in 0..depth {
            input.push_str(OPEN);
        }
        input.push(']');
        input.push_str(siblings);
        input.push('}');
        for _ in 1..depth {
            input.push_str(CLOSE);
        }
        input
    }
}

impl Item {
    pub fn try_new(tags: &[&str]) -> Result<Self, Error> {
        let mut values = Global.try_vec(tags.len()).map_err(Error::Allocation)?;
        for tag in tags {
            values.push(Text::try_copy(tag)?);
        }
        Ok(Self {
            id: 1,
            name: Text::try_copy("Alpha")?,
            category: Text::try_copy("electronics")?,
            stock: Stock {
                price: 328,
                quantity: 15,
                active: true,
            },
            tags: values,
            rating: Rating {
                score: 48,
                count: 127,
            },
            total: 14760,
        })
    }
}

impl Catalog {
    pub fn try_new(count: u32) -> Result<Self, Error> {
        let mut items = Global.try_vec(count as usize).map_err(Error::Allocation)?;
        for _ in 0..count {
            items.push(Item::try_new(&["fast", "new"])?);
        }
        Ok(Self {
            items,
            count: u64::from(count),
        })
    }
}
