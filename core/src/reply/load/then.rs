use crate::{files, reply};

/// what goes out behind the text of an answer
pub enum Then {
    File(files::Rest),
    Lines(reply::Owed),
    /// the answer itself, once its file is open: nothing of it is out
    Later(files::Later),
}
