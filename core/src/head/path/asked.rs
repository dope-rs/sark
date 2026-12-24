use crate::{head, pack::rows, request};

/// the path that a block asks for
#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum Asked<'b> {
    #[default]
    Text,
    Known(&'static head::Path),
    Coded(Rest<'b>),
}

/// a path that was found, and the code of what stands behind it
#[derive(Clone, Copy, Debug)]
pub(crate) struct Rest<'b> {
    pub(crate) path: &'static head::Path,
    pub(crate) code: &'b [u8],
    pub(crate) left: usize,
    pub(crate) part: i64,
}

impl<'b> Rest<'b> {
    pub(crate) const fn asked(path: &'static head::Path, code: &'b [u8]) -> Self {
        Self {
            path,
            code,
            left: 8 * code.len() - path.from(),
            part: 0,
        }
    }

    pub(crate) fn open(path: &'static head::Path, code: &'b [u8]) -> Option<Self> {
        use crate::request::Part;
        let (part, left) = Part::coded(code, path.bits())?;
        Some(Self {
            path,
            code,
            left,
            part,
        })
    }

    #[inline(always)]
    pub(crate) const fn put(self, place: &mut Asked<'b>) -> head::Look {
        *place = Asked::Coded(self);
        head::Look::Read(self.mark())
    }

    /// the target in the letters that `pad` takes
    #[cold]
    #[inline(never)]
    pub(crate) fn letters<'t>(
        self,
        pad: &'t mut rows::Pad,
    ) -> Result<request::Target<'t>, rows::Fault> {
        let asked = self.path.into();
        pad.cut(0);
        let row = pad.path(&asked, self.code)?;
        if row.mark & rows::Entry::BAD != 0 {
            return Err(rows::Fault::Bad);
        }
        let value = row.field.value.of(pad.text());
        Ok(match asked {
            Asked::Known(path) => request::Target {
                path: path.text.as_bytes(),
                query: value,
            },
            _ => request::Target::split(value, row.fact),
        })
    }

    /// the letters of its query, of the pairs in the last `left` bits of its code
    #[cold]
    #[inline(never)]
    pub(crate) fn query(self, pad: &mut rows::Pad, left: usize) -> Result<&[u8], rows::Fault> {
        pad.cut(0);
        let (value, is_bad) = pad.query(self.code, 8 * self.code.len() - left)?;
        if is_bad {
            return Err(rows::Fault::Bad);
        }
        Ok(value.of(pad.text()))
    }

    pub(crate) const fn mark(&self) -> u64 {
        self.path.mark() + rows::Entry::room(self.code)
    }
}

impl From<&'static head::Path> for Asked<'_> {
    fn from(path: &'static head::Path) -> Self {
        if path.is_open() {
            Self::Text
        } else {
            Self::Known(path)
        }
    }
}
