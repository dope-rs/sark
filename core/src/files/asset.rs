use crate::{
    files::{self, shown},
    head, reply,
};
use std::{ops, rc};

const RANGE: &reply::Field = &reply::Field::new(head::Name::new("content-range"));

/// a file in all its codings, the head of each spelled for every wire
pub struct Asset {
    media: &'static str,
    changed: u64,
    /// the codings that are there, the one we like best first, the file as it is last
    forms: Vec<shown::Shown>,
}

impl Asset {
    /// how a file that lies packed beside its plain one ends: gzip, brotli
    pub const ENDS: [&[u8]; 2] = [b".gz", b".br"];

    /// a file by its name, as it is and packed (gzip, brotli) as far as that lies beside it
    pub fn new(
        name: impl AsRef<[u8]>,
        changed: u64,
        plain: files::Form,
        packed: [Option<files::Form>; 2],
    ) -> Self {
        let media = media(name.as_ref());
        let varies = packed.iter().any(Option::is_some);
        let [gzip, brotli] = packed;
        let forms = [
            (head::Coding::Brotli, brotli),
            (head::Coding::Gzip, gzip),
            (head::Coding::Plain, Some(plain)),
        ];
        let forms = forms.into_iter().filter_map(|(coding, form)| {
            let kind = (media, changed);
            Some(shown::Shown::new(kind, varies, (coding, form?)))
        });
        Self {
            media,
            changed,
            forms: forms.collect(),
        }
    }

    /// the form in this coding, if it is sent from the disk
    pub(super) fn far(&self, coding: head::Coding) -> Option<(&shown::Shown, &files::Far)> {
        let shown = self.forms.iter().find(|shown| shown.coding == coding)?;
        match &shown.form.body {
            files::Body::Far(far) => Some((shown, far)),
            files::Body::Here(_) => None,
        }
    }

    /// the same file as it lies there now, in this coding alone
    pub(super) fn again(
        &self,
        coding: head::Coding,
        facts: &files::Facts,
        far: files::Far,
    ) -> Self {
        let (tag, body) = (facts.tag(), files::Body::Far(far));
        let kind = (self.media, facts.changed);
        let form = (coding, files::Form { tag, body });
        Self {
            media: self.media,
            changed: facts.changed,
            forms: vec![shown::Shown::new(kind, self.forms.len() > 1, form)],
        }
    }

    pub fn send<C: reply::Carrier, H: reply::Headers>(
        self: rc::Rc<Self>,
        out: reply::Out<'_, C, H>,
    ) -> reply::Sent {
        use crate::{Status, files::want::Want, reply::Response as _};
        let (offer, terms) = out.wants();
        let Some(shown) = offer.accept.pick(&self.forms) else {
            use crate::Refusal;
            return Refusal::Accept.send(out);
        };
        let Some(terms) = terms else {
            return shown.send(&self, out);
        };
        let form = &shown.form;
        let size = form.size();
        match Want::of(terms, &form.tag, self.changed, size) {
            Want::Whole => shown.send(&self, out),
            Want::Part(range) => {
                let Some(open) = form.open() else {
                    return out.later(self.clone(), shown.coding);
                };
                use crate::files::shown::Kind;
                let kind = Kind {
                    media: self.media,
                    size: range.end - range.start,
                    coding: shown.coding,
                };
                let span = Span(Some(range.clone()), size);
                let out = out.status(Status::PARTIAL_CONTENT);
                open.part(out.with(kind).with(&shown.known).with(span), range)
            }
            Want::Fresh => out.status(Status::NOT_MODIFIED).with(&shown.known).blank(),
            Want::Failed => out.status(Status::PRECONDITION_FAILED).blank(),
            Want::Beyond => {
                let out = out.status(Status::RANGE_NOT_SATISFIABLE);
                out.with(Span(None, size)).blank()
            }
        }
    }

    /// what it holds of memory beside its texts, which count for themselves
    pub(super) fn weight(&self) -> usize {
        self.forms.iter().map(shown::Shown::weight).sum()
    }

    /// is one of its texts on its way to somebody
    pub(super) fn is_out(&self) -> bool {
        self.forms.iter().any(|shown| shown.form.is_out())
    }

    /// had one of its texts no place in memory
    pub(super) fn is_short(&self) -> bool {
        self.forms.iter().any(|shown| shown.form.is_short())
    }
}

struct Span(Option<ops::Range<u64>>, u64);

impl reply::Headers for Span {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.field(RANGE, self);
    }
}

impl reply::Value for Span {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run("bytes ");
        match &self.0 {
            Some(range) => {
                range.start.write(out);
                out.run("-");
                (range.end - 1).write(out);
            }
            None => out.run("*"),
        }
        out.run("/");
        self.1.write(out);
    }
}

fn media(name: &[u8]) -> &'static str {
    use crate::reply::{BYTES, HTML, JSON, PLAIN};
    let file = name.rsplit(|byte| *byte == b'/').next().unwrap_or(name);
    let mut parts = file.rsplitn(2, |byte| *byte == b'.');
    let (Some(end), Some(_)) = (parts.next(), parts.next()) else {
        return BYTES.name;
    };
    match &*end.to_ascii_lowercase() {
        b"html" | b"htm" => HTML.name,
        b"css" => "text/css; charset=utf-8",
        b"js" | b"mjs" => "text/javascript; charset=utf-8",
        b"txt" | b"log" => PLAIN.name,
        b"md" => "text/markdown; charset=utf-8",
        b"csv" => "text/csv; charset=utf-8",
        b"xml" => "text/xml; charset=utf-8",
        b"json" | b"map" => JSON.name,
        b"webmanifest" => "application/manifest+json",
        b"wasm" => "application/wasm",
        b"pdf" => "application/pdf",
        b"zip" => "application/zip",
        b"gz" => "application/gzip",
        b"svg" => "image/svg+xml",
        b"png" => "image/png",
        b"jpg" | b"jpeg" => "image/jpeg",
        b"gif" => "image/gif",
        b"webp" => "image/webp",
        b"avif" => "image/avif",
        b"ico" => "image/x-icon",
        b"woff2" => "font/woff2",
        b"woff" => "font/woff",
        b"ttf" => "font/ttf",
        b"otf" => "font/otf",
        b"mp4" => "video/mp4",
        b"webm" => "video/webm",
        b"mp3" => "audio/mpeg",
        b"ogg" => "audio/ogg",
        b"wav" => "audio/wav",
        _ => BYTES.name,
    }
}
