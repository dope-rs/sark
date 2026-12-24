use crate::{
    json::{derive, source},
    reply,
};
use o3::{data::bytes::write, proof::decimal};

/// what values are written into, and what went wrong on the way
pub struct Writer<'a> {
    out: reply::Sheet<'a>,
    fault: Option<crate::Error>,
}

impl<'a> Writer<'a> {
    pub const fn new(out: reply::Sheet<'a>) -> Self {
        Self { out, fault: None }
    }

    /// the text of a value, as an answer would say it
    ///
    /// ```
    /// let text = sark::json::Writer::text(&[Some(1), None])?;
    /// assert_eq!(text, "[1,null]");
    /// # Ok::<(), sark::Error>(())
    /// ```
    pub fn text<M, T: crate::Encode<M> + ?Sized>(value: &T) -> crate::Result<String> {
        let mut out = Vec::with_capacity(value.least());
        Self::append(value, &mut out)?;
        Ok(String::from_utf8(out)?)
    }

    /// the text of a value behind what stands in `out`, which stays as it was if there is none
    ///
    /// ```
    /// let mut page = b"event: ".to_vec();
    /// sark::json::Writer::append(&(7, "sold"), &mut page)?;
    /// assert_eq!(page, br#"event: [7,"sold"]"#);
    /// # Ok::<(), sark::Error>(())
    /// ```
    pub fn append<M, T: crate::Encode<M> + ?Sized>(
        value: &T,
        out: &mut Vec<u8>,
    ) -> crate::Result<()> {
        use std::mem::take;
        let start = out.len();
        let mut sheet = reply::Sheet::from(take(out));
        let written = sheet.json(value, "");
        *out = sheet.into();
        if written.is_err() {
            out.truncate(start);
        }
        written
    }

    #[inline(always)]
    pub fn raw(&mut self, text: &str) {
        self.out.run(text);
    }

    #[inline(always)]
    pub fn run(&mut self, parts: impl write::Phrase) {
        self.out.run(parts);
    }

    #[inline(always)]
    pub fn string(&mut self, text: &str) {
        use o3::data::bytes::json::Quote;
        self.run(Quote(text));
    }

    #[inline(always)]
    pub fn number(&mut self, number: impl reply::Value) {
        number.write(&mut self.out);
    }

    #[inline(always)]
    pub fn float(&mut self, number: f64) {
        self.real(decimal::Real::double(number));
    }

    #[inline(always)]
    pub(super) fn real(&mut self, number: Option<decimal::Real>) {
        match number {
            Some(number) => self.run(number),
            None => self.raw("null"),
        }
    }

    /// for a text that is not made of our constants, which a coder leaves alone
    pub(super) fn plain(&mut self) -> Option<&mut Self> {
        self.out.plain()?;
        Some(self)
    }

    pub fn list<M, T: crate::Encode<M>>(&mut self, items: impl IntoIterator<Item = T>) {
        let end = self.items("[", items);
        self.run((end, "]"));
    }

    #[inline(always)]
    pub(super) fn items<M, T: crate::Encode<M>>(
        &mut self,
        head: impl write::Phrase,
        items: impl IntoIterator<Item = T>,
    ) -> Option<write::Told<derive::Close<T, M>, { derive::END }>> {
        use crate::json::source::Items;
        self.run(head);
        self.walk::<M, Items<_>>(items.into_iter())
    }

    /// writes a list up to the end of its last item, which goes with what follows
    #[inline(always)]
    pub(super) fn walk<'s, M, S: source::Source<M>>(
        &mut self,
        walk: S::Walk,
    ) -> Option<write::Told<derive::Close<S::Item<'s>, M>, { derive::END }>> {
        if const { derive::Ends::<S::Item<'s>, M>::SIZE < 16 } {
            self.each::<16, M, S>(walk)
        } else {
            use crate::json::derive::LEAD;
            self.each::<LEAD, M, S>(walk)
        }
    }

    #[inline(always)]
    fn each<'s, const N: usize, M, S: source::Source<M>>(
        &mut self,
        mut walk: S::Walk,
    ) -> Option<write::Told<derive::Close<S::Item<'s>, M>, { derive::END }>> {
        let mut end = None;
        let mut lead = const { &derive::Ends::<S::Item<'s>, M>::first::<N>(S::APART) };
        while let Some(item) = S::next(&mut walk) {
            match item {
                Ok(item) => {
                    let rest = crate::Encode::field(&item, self, lead);
                    self.run(rest);
                }
                Err(error) => {
                    self.fail(error.into());
                    break;
                }
            }
            end = Some(write::Told::NEW);
            if self.out.is_over() {
                break;
            }
            lead = const { &derive::Ends::<S::Item<'s>, M>::next::<N>(S::APART) };
        }
        end
    }

    pub fn fail(&mut self, error: crate::Error) {
        self.fault.get_or_insert(error);
    }

    pub fn finish(self) -> (reply::Sheet<'a>, crate::Result<()>) {
        (self.out, self.fault.map_or(Ok(()), Err))
    }
}
