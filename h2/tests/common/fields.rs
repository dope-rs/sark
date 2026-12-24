use sark::{json, reply};

pub struct Fields(pub usize);

impl reply::Headers for Fields {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        for _ in 0..self.0 {
            lines.field(
                const {
                    use sark::{head::Name, reply::Field};
                    &Field::new(Name::answer("x-count"))
                },
                &42u32,
            );
        }
    }
}

/// a body that breaks off behind its head, and the status that its error has
pub struct Broken(pub sark::Status);

impl sark::Encode for Broken {
    fn encode(&self, out: &mut json::Writer<'_>) {
        use sark::Error;
        out.raw("[1");
        out.fail(Error::literal(self.0, "broken"));
    }
}

static DONE: reply::Line = reply::Line::new(sark::header!("x-done"), "yes");

pub struct Done;

impl reply::Headers for Done {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.line(&DONE);
    }
}
