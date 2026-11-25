use crate::{
    macros::tokens::local,
    request::bodies::task::{Output, Task, finish},
    runtime::paths::Paths,
};

pub(super) struct Retain<'a> {
    pub(super) task: Task<'a>,
    pub(super) segmented: bool,
}

impl Retain<'_> {
    pub(super) fn build(self, paths: &Paths) -> Output {
        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let [error, storage, id, input, budget, observer, part, task_body, released] = [
            "error", "__sark_body_storage", "id", "input", "budget", "observer",
            "part", "__sark_task_body", "__sark_released",
        ].map(local);
        let shape = quote::quote! {
            #ns_http::o3::buffer::segments::Shape<
                #ns_http::o3::buffer::resident::Shared<'d>
            >
        };
        let (body, initial, empty, part_type, output, push_error, push, poll, reject, step_error) =
            if self.segmented {
                (
                    shape.clone(),
                    quote::quote!(#storage),
                    quote::quote!(#ns_http::o3::buffer::segments::Shape::Empty),
                    quote::quote!(()),
                    quote::quote!(#ns_http::request::Segments::new(self.id, self.body)),
                    quote::quote!(#ns_http::o3::buffer::segments::assembly::Error),
                    quote::quote!(self.body.try_append(#input)),
                    quote::quote! {
                        #ns_core::body::Step::Ready { output: (), released: #released }
                    },
                    quote::quote!(match #error {}),
                    quote::quote!(::core::convert::Infallible),
                )
            } else {
                (
                    quote::quote! {
                        #ns_http::o3::buffer::segments::Flatten<
                            #ns_http::o3::buffer::resident::Shared<'d>
                        >
                    },
                    quote::quote!(#ns_http::o3::buffer::segments::Flatten::new(#storage)),
                    quote::quote! {
                        #ns_http::o3::buffer::segments::Flatten::new(
                            #ns_http::o3::buffer::segments::Shape::Empty,
                        )
                    },
                    quote::quote!(#ns_http::o3::buffer::resident::Shared<'d>),
                    quote::quote!(#ns_http::request::Bytes::new(self.id, #part)),
                    quote::quote!(#ns_http::o3::buffer::segments::flatten::Error),
                    quote::quote!(self.body.try_extend(#input)),
                    quote::quote! {
                        match self.body.try_step(#budget) {
                            ::core::result::Result::Ok(::core::ops::ControlFlow::Break(#part)) => {
                                #ns_core::body::Step::Ready {
                                    output: #part, released: #released,
                                }
                            }
                            ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(())) => {
                                #ns_core::body::Step::Pending { released: #released }
                            }
                            ::core::result::Result::Err(#error) => {
                                #ns_core::body::Step::Failed {
                                    error: #error, released: #released,
                                }
                            }
                        }
                    },
                    quote::quote! {
                        match #error {
                            #ns_http::o3::buffer::storage::AllocError::Exhausted(_) => {
                                #ns_core::route::Reject::Unavailable
                            }
                            #ns_http::o3::buffer::storage::AllocError::Capacity(_) => {
                                #ns_core::route::Reject::Internal
                            }
                        }
                    },
                    quote::quote!(#ns_http::o3::buffer::storage::AllocError),
                )
            };
        let unwrap_push = if self.segmented {
            proc_macro2::TokenStream::new()
        } else {
            quote::quote! {
                let #error = match #error {
                    #ns_http::o3::buffer::segments::flatten::Error::Finished => {
                        return #ns_core::route::Reject::BadRequest;
                    }
                    #ns_http::o3::buffer::segments::flatten::Error::Assembly(#error) => #error,
                };
            }
        };
        let ready = finish(&self.task);
        let finish_input = self.task.finish_input();
        let own = self.task.own();
        let start = self.task.start(
            paths,
            &own,
            quote::quote!(::core::convert::Infallible),
            quote::quote!(match #error {}),
            quote::quote! { id: #id, body: #initial, },
            quote::quote! { id: #id, body: #empty, },
        );
        let request = self.task.names.request;
        let builder = self.task.names.builder;
        Output {
            declaration: quote::quote! {
                id: #ns_http::request::Id<'d>,
                body: #body,
            },
            definition: quote::quote! {
                impl<'d> #ns_core::route::TaskBuild<'d> for #builder<'d> {
                    type Part = #part_type;
                    type Output = #request<'d>;
                    type StepError = #step_error;

                    fn reject(#error: Self::StepError) -> #ns_core::route::Reject {
                        #reject
                    }

                    #finish_input

                    fn poll(
                        &mut self,
                        #budget: ::core::num::NonZero<::core::primitive::usize>,
                        #input: #ns_core::manifold::stream::Boundary,
                    ) -> #ns_core::body::Step<Self::Part, Self::StepError> {
                        let #released = #ns_core::body::credit::Amount::new(
                            0, #ns_http::o3::buffer::segments::Count::EMPTY,
                        );
                        if matches!(#input, #ns_core::manifold::stream::Boundary::More) {
                            return #ns_core::body::Step::NeedInput { released: #released };
                        }
                        #poll
                    }

                    fn finish(self, #part: Self::Part) -> Self::Output {
                        let #task_body = #output;
                        #ready
                    }
                }

                impl<'d> #ns_core::route::Push<'d> for #builder<'d> {
                    type Error = #ns_http::o3::mem::Rejected<#shape, #push_error>;

                    fn reject_push(#error: Self::Error) -> #ns_core::route::Reject {
                        use #ns_core::route::Reject;
                        use #ns_http::o3::{alloc, buffer::segments::assembly};
                        let #error = #error.discard();
                        #unwrap_push
                        match #error {
                            assembly::Error::Metadata(alloc::Error::Exhausted)
                            | assembly::Error::Nodes {
                                allocation: alloc::Error::Exhausted, ..
                            }
                            | assembly::Error::Descriptors {
                                allocation: alloc::Error::Exhausted, ..
                            } => Reject::Unavailable,
                            assembly::Error::Metadata(alloc::Error::Overflow)
                            | assembly::Error::Nodes {
                                allocation: alloc::Error::Overflow, ..
                            }
                            | assembly::Error::Descriptors {
                                allocation: alloc::Error::Overflow, ..
                            }
                            | assembly::Error::Total(_) => Reject::Internal,
                        }
                    }

                    fn observe<C: ::core::marker::Copy, S: ::core::marker::Copy, O: #ns_core::life::Observer<C, S>>(
                        #error: &Self::Error,
                        #observer: &mut O,
                    ) {
                        #observer.diagnostic(#error.error());
                    }

                    fn push(&mut self, #input: #shape) -> ::core::result::Result<(), Self::Error> {
                        #push
                    }
                }
            },
            reject: quote::quote!(match #error {}),
            ty: quote::quote!(#builder<'d>),
            start,
        }
    }
}
