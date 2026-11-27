pub use o3::buffer::segments::source::Scoped;

/// Lifetime-independent HTTP body preserving its physical segments.
pub type Retained = o3::buffer::segments::source::Sequence<'static>;

const _: () = assert!(std::mem::size_of::<Retained>() <= 4 * std::mem::size_of::<usize>());
