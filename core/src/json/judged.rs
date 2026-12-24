use o3::data::bytes::json;

/// a text that a reader has judged
pub(super) struct Judged<T>(pub(super) T);

impl<T> json::Trusted for Judged<T> {
    type Text = T;

    fn into_text(self) -> T {
        self.0
    }
}
