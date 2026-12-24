/// a value as JSON, by each way that writes it
pub trait Text<M = ()>: sark::Encode<M> + Sized {
    fn write(&self) -> String {
        use sark::{json::Writer, reply::Sheet};
        let mut out = Writer::new(Sheet::default());
        self.encode(&mut out);
        let (mut sheet, result) = out.finish();
        result.expect("encode");
        let text = Writer::text(self).expect("field");
        assert_eq!(sheet.text(), text.as_bytes());
        text
    }

    /// what a text says, which is written again as it was
    fn both(input: &str) -> Self
    where
        Self: for<'a> sark::Decode<'a>,
    {
        use sark::json::Reader;
        let value: Self = Reader::parse(input.as_bytes()).expect(input);
        assert_eq!(value.write(), input);
        let least = value.least();
        assert!(Self::LEAST <= least && least <= input.len());
        value
    }
}

impl<T: sark::Encode<M>, M> Text<M> for T {}
