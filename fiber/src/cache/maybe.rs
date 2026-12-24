use sark::reply;

/// what a load finds: a value that is written down, or maybe none
pub trait Maybe<M> {
    type Kind;
    type Value: reply::Body<Self::Kind>;
    /// the same with an entry in place of the value
    type Of<T>;

    fn value(self) -> Option<Self::Value>;
    fn of<T>(found: Option<T>) -> sark::Result<Self::Of<T>>;
}

impl<M, V: reply::Body<M>> Maybe<(M,)> for V {
    type Kind = M;
    type Value = V;
    type Of<T> = T;

    fn value(self) -> Option<V> {
        Some(self)
    }

    fn of<T>(found: Option<T>) -> sark::Result<T> {
        use sark::Status;
        Ok(found.ok_or(Status::NOT_FOUND)?)
    }
}

impl<M, V: reply::Body<M>> Maybe<Option<M>> for Option<V> {
    type Kind = M;
    type Value = V;
    type Of<T> = Option<T>;

    fn value(self) -> Option<V> {
        self
    }

    fn of<T>(found: Option<T>) -> sark::Result<Option<T>> {
        Ok(found)
    }
}
