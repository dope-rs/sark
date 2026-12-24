use sark::reply;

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

static DONE: reply::Line = reply::Line::new(sark::header!("x-done"), "yes");

pub struct Done;

impl reply::Headers for Done {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.line(&DONE);
    }
}
