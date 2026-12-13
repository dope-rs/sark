use dope::core::driver;
use std::marker::PhantomData;

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(driver = 'd)]
pub struct Listeners<'d, A, B> {
    #[pin]
    #[app]
    first: A,
    #[pin]
    #[app]
    second: B,
    #[dispatcher(state)]
    driver: PhantomData<driver::Reference<'d>>,
}

impl<A, B> Listeners<'_, A, B> {
    pub fn new(first: A, second: B) -> Self {
        Self {
            first,
            second,
            driver: PhantomData,
        }
    }
}
