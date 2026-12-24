use crate::{
    head,
    json::{
        self,
        doc::{chart, print, row, tape},
    },
    reply, request,
};
use o3::data::{self, bytes::write};

/// any JSON, judged and kept as it was written: its lists can be turned round, its numbers stay letter by letter
pub struct Document {
    text: data::bytes::text::Str<Vec<u8>>,
    index: chart::Chart,
    count: usize,
}

struct Arrays<'a> {
    rows: &'a mut [row::Row],
    lists: &'a [chart::List],
}

impl Document {
    pub fn arrays(&mut self) -> impl Iterator<Item = json::Array<'_>> {
        Arrays {
            rows: &mut self.index.rows,
            lists: &self.index.lists,
        }
    }

    fn read(text: &[u8], mode: tape::Mode, room: usize) -> Option<(Self, usize)> {
        use crate::json::doc::tape::{FEW, Tape};
        let mut scan = Tape::read(text, mode)?;
        let count = scan.count;
        let mut index = if count <= FEW {
            let mut lanes = [b']'; FEW * 8 + 256];
            chart::Chart::read::<FEW>(&mut scan, room, &mut [0; FEW * 3 + 32], &mut lanes)?
        } else {
            let mut lanes = vec![b']'; 5 * count + 256];
            let mut work = vec![0; 2 * count + count / 2 + 40];
            chart::Chart::read::<256>(&mut scan, room, &mut work, &mut lanes)?
        };
        let mut bytes = scan.bytes;
        if scan.is_coded {
            use crate::json::doc::coded::strings;
            let text = &mut bytes[tape::FRONT..];
            index.size -= strings(text, &mut index.rows[..count], &scan.words)?;
        }
        let text = data::bytes::text::Str::new(bytes).ok()?;
        Some((Self { text, index, count }, scan.len))
    }
}

impl<'a> Iterator for Arrays<'a> {
    type Item = json::Array<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let &chart::List { first, count, .. } = self.lists.split_off_last()?;
        self.rows.split_off_mut((first + count) as usize..)?;
        Some(json::Array::new(self.rows.split_off_mut(first as usize..)?))
    }
}

impl crate::Decode<'_> for Document {
    fn decode(input: &mut json::Reader<'_>) -> Result<Self, json::Error> {
        use crate::request::Invalid;
        let mut text = input.place.text();
        if text.len() > u32::MAX as usize {
            return Err(input.fail(Invalid::Long));
        }
        use o3::data::bytes::json::DEPTH;
        let read = if input.place.room != DEPTH || input.place.at != 0 {
            input.peek();
            Self::read(&text[input.place.at..], tape::Mode::Inner, input.place.room)
        } else {
            use crate::json::read::look::is_blank;
            while let [rest @ .., byte] = text
                && is_blank(*byte)
            {
                text = rest;
            }
            Self::read(text, tape::Mode::Plain, input.place.room)
                .or_else(|| Self::read(text, tape::Mode::Blank, input.place.room))
        };
        let Some((doc, len)) = read else {
            return Err(input.fail(Invalid::Long));
        };
        input.place.at += len;
        Ok(doc)
    }
}

impl crate::Encode for Document {
    fn encode(&self, out: &mut json::Writer<'_>) {
        let text: &str = self.text.as_ref();
        print::Print {
            text: &text[tape::FRONT..],
            rows: &self.index.rows,
            lists: &self.index.lists[self.index.flat..],
        }
        .run(self.count, out);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        self.index.size
    }
}

impl crate::Response for Document {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.write(self)
    }
}

impl reply::Body for Document {
    const MEDIA: &'static reply::Media = &reply::JSON;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        if self.index.size > out.spare() {
            let text: &[u8] = self.text.as_ref();
            out.text
                .reserve(head.most() + text.len() + print::Print::SLACK);
        }
        out.json(&self, head)
    }
}

impl<'a> head::Fields<'a> for Document {
    type Slots = ();
    type Held = head::Own<()>;
}

impl<'a> request::Argument<'a> for Document {
    const BODY: Option<request::Media> = Some(request::Media::Json);

    fn take(req: &request::Request<'a>, (): ()) -> Result<Self, crate::Refusal> {
        json::Reader::parse(req.body.get()).map_err(crate::Refusal::from)
    }
}
