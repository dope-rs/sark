use crate::{
    files::{self, shown},
    head, reply,
};
use std::{ops, rc};

const RANGE: &reply::Field = &reply::Field::new(head::Name::new("content-range"));

/// a file in all its codings, the head of each spelled for every wire
pub struct Asset {
    media: &'static reply::Media,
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
        match Want::of(terms, form.tag, self.changed, size) {
            Want::Whole => shown.send(&self, out),
            Want::Part(range) => {
                let Some(open) = form.open() else {
                    return out.later(self.clone(), shown.coding);
                };
                use crate::files::shown::Kind;
                let size = range.end - range.start;
                let kind = Kind {
                    media: self.media.name,
                    size,
                    coding: shown.coding,
                };
                let span = Span(Some(range.clone()), form.size());
                let out = out.status(Status::PARTIAL_CONTENT).with(kind);
                let lead = shown.lead(C::WIRE, Some(size));
                open.part((out.with(&shown.known).with(span), lead), range)
            }
            Want::Fresh => {
                let out = out.status(Status::NOT_MODIFIED).with(&shown.known);
                out.page().told(shown.lead(C::WIRE, None))
            }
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

fn media(name: &[u8]) -> &'static reply::Media {
    use crate::reply::{BYTES, HTML, JSON, PLAIN};
    let file = name.rsplit(|byte| *byte == b'/').next().unwrap_or(name);
    let mut parts = file.rsplitn(2, |byte| *byte == b'.');
    let (Some(end), Some(_)) = (parts.next(), parts.next()) else {
        return &BYTES;
    };
    match &*end.to_ascii_lowercase() {
        b"html" | b"htm" => &HTML,
        b"css" => const { &reply::Media::new("text/css; charset=utf-8") },
        b"js" | b"mjs" => const { &reply::Media::new("text/javascript; charset=utf-8") },
        b"txt" | b"log" => &PLAIN,
        b"md" => const { &reply::Media::new("text/markdown; charset=utf-8") },
        b"csv" => const { &reply::Media::new("text/csv; charset=utf-8") },
        b"xml" => const { &reply::Media::new("text/xml; charset=utf-8") },
        b"json" | b"map" => &JSON,
        b"webmanifest" => const { &reply::Media::new("application/manifest+json") },
        b"wasm" => const { &reply::Media::new("application/wasm") },
        b"pdf" => const { &reply::Media::new("application/pdf") },
        b"zip" => const { &reply::Media::new("application/zip") },
        b"gz" => const { &reply::Media::new("application/gzip") },
        b"svg" => const { &reply::Media::new("image/svg+xml") },
        b"png" => const { &reply::Media::new("image/png") },
        b"jpg" | b"jpeg" => const { &reply::Media::new("image/jpeg") },
        b"gif" => const { &reply::Media::new("image/gif") },
        b"webp" => const { &reply::Media::new("image/webp") },
        b"avif" => const { &reply::Media::new("image/avif") },
        b"ico" => const { &reply::Media::new("image/x-icon") },
        b"woff2" => const { &reply::Media::new("font/woff2") },
        b"woff" => const { &reply::Media::new("font/woff") },
        b"ttf" => const { &reply::Media::new("font/ttf") },
        b"otf" => const { &reply::Media::new("font/otf") },
        b"mp4" => const { &reply::Media::new("video/mp4") },
        b"webm" => const { &reply::Media::new("video/webm") },
        b"mp3" => const { &reply::Media::new("audio/mpeg") },
        b"ogg" => const { &reply::Media::new("audio/ogg") },
        b"wav" => const { &reply::Media::new("audio/wav") },
        _ => &BYTES,
    }
}
