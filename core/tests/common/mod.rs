pub mod desk;
mod odd;
mod text;

pub use odd::Odd;
pub use text::Text;

use sark::{head, request};

pub struct Ask<'a> {
    pub head: head::Head<'a>,
    body: request::Body<'a>,
}

impl<'a> Ask<'a> {
    pub fn new(query: &'a [u8], lines: &'a [u8], body: &'a [u8]) -> Self {
        use sark::{Verb, head::Lines, request::Target};
        let target = Target { path: b"/", query };
        let mut root = head::Head::new(lines, Verb::Get, target);
        root.lines = Lines::new(lines);
        Self {
            head: root,
            body: request::Body::new(body),
        }
    }

    pub fn request(&self) -> request::Request<'_> {
        request::Request::new(&self.head, self.body, &None)
    }

    pub fn pick<'r, T: request::Argument<'r, M>, M>(&'r self) -> Result<T, sark::Refusal> {
        T::take(&self.request(), self.head.read::<T>())
    }
}
