use crate::common::h1::terminal::success;

sark::define_route! {
    #[dual]
    pub(crate) App: () => {
        GET "/" => async(capacity = 1, body = discarded) success,
    }
}

sark::define_route! {
    #[dual]
    pub(crate) Headers: () => {
        HEAD "/" => async(capacity = 1, body = discarded) success,
    }
}
