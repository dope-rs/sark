use sark::reply;

static OK: reply::Line = reply::Line::new(sark::header!("grpc-status"), "0");

/// a call that ended well
pub(crate) struct Done;

impl reply::Headers for Done {
    const LINE: Option<&'static reply::Line> = Some(&OK);

    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.line(&OK);
    }
}
