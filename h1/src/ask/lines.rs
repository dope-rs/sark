use crate::ask;
use sark::reply;

const GZIP: &ask::Field = &ask::Field::new("accept-encoding", "gzip");

/// a request in its window, field by field
///
/// ```compile_fail,E0382
/// use sark_h1::ask::{Lines, Whole, Wrong};
///
/// fn write(lines: Lines<'_>) -> Result<Whole<'_>, Wrong> {
///     lines.body(b"one")?;
///     lines.header("late", 1)?.end()
/// }
/// ```
#[must_use]
pub struct Lines<'a> {
    sheet: reply::Sheet<'a>,
    verb: sark::Verb,
    gzip: bool,
}

impl<'a> Lines<'a> {
    pub fn open(
        sheet: reply::Sheet<'a>,
        base: &ask::Base,
        verb: sark::Verb,
        path: &str,
    ) -> Result<Self, ask::Wrong> {
        use crate::ask::head::judged;
        let path = judged(verb, path)?;
        Ok(Self::lay(sheet, base, verb, (path, b"")))
    }

    pub fn start(sheet: reply::Sheet<'a>, base: &ask::Base, head: &ask::Head) -> Self {
        Self::lay(sheet, base, head.verb, head.parts())
    }

    fn lay(
        mut sheet: reply::Sheet<'a>,
        base: &ask::Base,
        verb: sark::Verb,
        (path, fields): (&[u8], &[u8]),
    ) -> Self {
        let target = ((verb.as_str(), " "), (base.path.as_str(), path));
        sheet.run((target, (base.lines.as_slice(), fields)));
        Self {
            sheet,
            verb,
            gzip: false,
        }
    }

    /// asks for gzip: such an answer is unpacked, and its lines do not show it
    pub fn gzip(self) -> Self {
        Self {
            gzip: true,
            ..self.field(GZIP)
        }
    }

    pub fn field(mut self, field: &'static ask::Field) -> Self {
        self.sheet.run(&field.0);
        self
    }

    pub fn header(mut self, name: &str, value: impl reply::Value) -> Result<Self, ask::Wrong> {
        use crate::ask::field::line;
        line(&mut self.sheet, name, value)?;
        Ok(self)
    }

    pub fn end<'l>(self) -> Result<ask::Whole<'l>, ask::Wrong> {
        self.body(b"")
    }

    pub fn body<'l>(self, bytes: &[u8]) -> Result<ask::Whole<'l>, ask::Wrong> {
        self.close(bytes.len(), bytes, None)
    }

    pub fn load(self, load: &reply::Load) -> Result<ask::Whole<'_>, ask::Wrong> {
        self.close(load.as_ref().len(), b"", Some(load))
    }

    fn close<'l>(
        mut self,
        size: usize,
        near: &[u8],
        load: Option<&'l reply::Load>,
    ) -> Result<ask::Whole<'l>, ask::Wrong> {
        use o3::proof::decimal::Printer;
        let is_told = size != 0
            || matches!(
                self.verb,
                sark::Verb::Post | sark::Verb::Put | sark::Verb::Patch
            );
        let size = is_told.then(|| ("Content-Length: ", (Printer::new(size), "\r\n")));
        self.sheet.run((size, ("\r\n", near)));
        match self.sheet.finish() {
            None => Ok(ask::Whole {
                verb: self.verb,
                load,
                gzip: self.gzip,
            }),
            Some(_) => Err(ask::Wrong::Space),
        }
    }
}
