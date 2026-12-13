pub trait Request {
    type Empty<'s>
    where
        Self: 's;
    type Selected<'s>
    where
        Self: 's;

    fn has_input(&self) -> bool;
    fn has_work(&self) -> bool;
}

pub(super) trait Pending<R> {
    fn has_work(self) -> bool;
}

impl<R> Pending<R> for bool {
    fn has_work(self) -> bool {
        self
    }
}

impl<R: Request> Pending<R> for Option<&R> {
    fn has_work(self) -> bool {
        self.is_some_and(Request::has_work)
    }
}
