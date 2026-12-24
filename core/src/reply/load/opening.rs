use crate::reply;

/// the head of an answer whose body follows, its lines spelled for its wire
pub struct Opening {
    pub(crate) media: &'static reply::Media,
    pub(crate) lines: Vec<u8>,
}

impl reply::Headers for Opening {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.text(&self.lines);
    }
}

impl Opening {
    pub fn send<C: reply::Carrier, H: reply::Headers>(
        self,
        out: reply::Out<'_, C, H>,
    ) -> reply::Opened {
        let media = self.media;
        out.with(self).open(media)
    }
}
