use core::{convert::Infallible, ops::ControlFlow};
use o3::buffer;
use sark_core::route::guard;
use sark_core::{
    http::{
        h1::{head::line, target},
        method,
    },
    request,
};

pub trait Check<'d, State, G: guard::Guard<State>, Method> {
    fn check<'req>(
        &'req self,
        method: Method,
        app: &'req State,
    ) -> ControlFlow<G::Reply<'req, 'd, ()>, ()>
    where
        'd: 'req,
        State: 'req,
        Method: 'req;
}

impl<'d, Source, State> Check<'d, State, (), ()> for Source {
    fn check<'req>(&'req self, _: (), _: &'req State) -> ControlFlow<Infallible, ()>
    where
        'd: 'req,
        State: 'req,
    {
        ControlFlow::Continue(())
    }
}

impl<'d, 'method, S, P, State, G> Check<'d, State, G, &'method method::Method>
    for line::Request<S, P>
where
    S: buffer::raw::Source,
    P: line::Data,
    G: guard::Guard<State>,
{
    fn check<'req>(
        &'req self,
        method: &'method method::Method,
        app: &'req State,
    ) -> ControlFlow<G::Reply<'req, 'd, ()>, ()>
    where
        'd: 'req,
        State: 'req,
        'method: 'req,
    {
        let form = match self.plan().form() {
            target::Form::Origin | target::Form::Absolute => request::Form::Path,
            target::Form::Authority => request::Form::Authority,
            target::Form::Asterisk => request::Form::Asterisk,
        };
        G::check::<()>(
            guard::Head::from_parts(method, form, self.path(), self.authority()),
            app,
        )
    }
}
