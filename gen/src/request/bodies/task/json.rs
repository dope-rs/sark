use crate::{
    macros::tokens::local,
    request::bodies::task::{Output, Task, finish},
    runtime::paths::Paths,
};

pub(super) fn build(task: Task<'_>, paths: &Paths, json: &syn::Type) -> Output {
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let ns_json = &paths.json;
    let [body, storage, id, error, len, budget, progress, released] = [
        "body", "__sark_body_storage", "id", "error", "body_len", "budget",
        "progress", "__sark_released",
    ].map(local);
    let [task_body, observer, size, add, count, segment, segments] = [
        "__sark_task_body", "observer", "len", "add", "current", "segment", "segments",
    ].map(local);
    let ready = finish(&task);
    let finish_length = task.length.then(|| quote::quote!(self.body_len = #len;));
    let mut own = task.own();
    own.extend(quote::quote! {
        let #body = #ns_json::segment::Decoder::try_scoped(#storage, #id)
            .map_err(#ns_core::route::Input::Body)?;
    });
    let start = task.start(
        paths,
        &own,
        quote::quote!(#ns_json::segment::Create),
        quote::quote! {
            match #error {
                #ns_json::segment::Create::Exhausted => #ns_core::route::Reject::Unavailable,
                #ns_json::segment::Create::Overflow => #ns_core::route::Reject::Internal,
            }
        },
        quote::quote!(body: #body,),
        quote::quote! {
            body: #ns_json::segment::Decoder::try_feed(#id)
                .map_err(#ns_core::route::Input::Body)?,
        },
    );
    let request = task.names.request;
    let builder = task.names.builder;
    Output {
        declaration: quote::quote! {
            body: #ns_json::segment::Decoder<'d,
                <#json as #ns_json::segment::IntoRequest>::Request<'d>,
                #ns_http::request::Id<'d>>,
        },
        definition: quote::quote! {
            impl<'d> #ns_core::route::TaskBuild<'d> for #builder<'d> {
                type Part = <#json as #ns_json::segment::IntoRequest>::Request<'d>;
                type Output = #request<'d>;
                type StepError = #ns_json::parsing::Error<'d>;

                fn reject(#error: Self::StepError) -> #ns_core::route::Reject {
                    match #error {
                        #ns_json::parsing::Error::Missing(_) => #ns_core::route::Reject::BadRequest,
                        #ns_json::parsing::Error::Parse(
                            #ns_json::Error::Invalid | #ns_json::Error::Depth
                            | #ns_json::Error::Token(_),
                        ) => #ns_core::route::Reject::BadRequest,
                        #ns_json::parsing::Error::Parse(
                            #ns_json::Error::Storage(#ns_json::Storage::Exhausted(_))
                            | #ns_json::Error::Allocation(#ns_json::o3::alloc::Error::Exhausted)
                            | #ns_json::Error::Exhausted(_) | #ns_json::Error::Retain(_),
                        ) => #ns_core::route::Reject::Unavailable,
                        #ns_json::parsing::Error::Parse(
                            #ns_json::Error::Storage(#ns_json::Storage::Capacity(_))
                            | #ns_json::Error::Allocation(#ns_json::o3::alloc::Error::Overflow)
                            | #ns_json::Error::InputLength { .. }
                            | #ns_json::Error::InputSegments { .. }
                            | #ns_json::Error::OutputLength(_),
                        ) => #ns_core::route::Reject::Internal,
                    }
                }

                fn finish_input(&mut self, #len: ::core::primitive::usize) {
                    #finish_length
                    self.body.close();
                }

                fn poll(
                    &mut self,
                    #budget: ::core::num::NonZero<::core::primitive::usize>,
                    _: #ns_core::manifold::stream::Boundary,
                ) -> #ns_core::body::Step<Self::Part, Self::StepError> {
                    let #progress = self.body.poll(#budget);
                    let #released = #ns_core::body::credit::Amount::new(
                        self.body.take_bytes(), self.body.take_chunks(),
                    );
                    match #progress {
                        #ns_json::segment::Progress::Failed(#error) => {
                            #ns_core::body::Step::Failed { error: #error, released: #released }
                        }
                        #ns_json::segment::Progress::NeedInput => {
                            #ns_core::body::Step::NeedInput { released: #released }
                        }
                        #ns_json::segment::Progress::Pending => {
                            #ns_core::body::Step::Pending { released: #released }
                        }
                        #ns_json::segment::Progress::Ready(#task_body) => {
                            #ns_core::body::Step::Ready { output: #task_body, released: #released }
                        }
                    }
                }

                fn finish(self, #task_body: Self::Part) -> Self::Output {
                    #ready
                }
            }

            impl<'d> #ns_core::route::Push<'d> for #builder<'d> {
                type Error = #ns_json::segment::Push<'d>;

                fn reject_push(#error: Self::Error) -> #ns_core::route::Reject {
                    match #error {
                        #ns_json::segment::Push::Complete(_)
                        | #ns_json::segment::Push::Length { .. }
                        | #ns_json::segment::Push::Segments { .. } => #ns_core::route::Reject::BadRequest,
                        #ns_json::segment::Push::Allocation {
                            error: #ns_json::o3::alloc::Error::Exhausted, ..
                        } => #ns_core::route::Reject::Unavailable,
                        #ns_json::segment::Push::Allocation {
                            error: #ns_json::o3::alloc::Error::Overflow, ..
                        } => #ns_core::route::Reject::Internal,
                    }
                }

                fn observe<C: ::core::marker::Copy, S: ::core::marker::Copy, O: #ns_core::life::Observer<C, S>>(
                    #error: &Self::Error,
                    #observer: &mut O,
                ) {
                    match #error {
                        #ns_json::segment::Push::Complete(_) => #observer.diagnostic(&"complete"),
                        #ns_json::segment::Push::Length { len: #size, add: #add, .. } => {
                            #observer.diagnostic(&("length", #size, #add));
                        }
                        #ns_json::segment::Push::Segments { current: #count, add: #add, .. } => {
                            #observer.diagnostic(&("segments", #count, #add));
                        }
                        #ns_json::segment::Push::Allocation { error: #error, .. } => {
                            #observer.diagnostic(#error);
                        }
                    }
                }

                fn push(
                    &mut self,
                    mut #segments: #ns_http::o3::buffer::segments::Shape<
                        #ns_http::o3::buffer::resident::Shared<'d>
                    >,
                ) -> ::core::result::Result<(), Self::Error> {
                    while let ::core::option::Option::Some(#segment) = #segments.pop_front() {
                        self.body.try_push(#segment)?;
                    }
                    ::core::result::Result::Ok(())
                }
            }
        },
        reject: quote::quote! {
            <#builder<'req> as #ns_core::route::TaskBuild<'req>>::reject(#error)
        },
        ty: quote::quote!(#builder<'d>),
        start,
    }
}
