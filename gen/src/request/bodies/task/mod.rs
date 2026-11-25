use crate::{macros::tokens::local, runtime::paths::Paths};
use super::Source;

mod json;
mod retain;

pub(in crate::request) struct Names<'tokens> {
    pub(in crate::request) request: &'tokens syn::Ident,
    pub(in crate::request) builder: &'tokens syn::Ident,
    pub(in crate::request) params: &'tokens proc_macro2::TokenStream,
    pub(in crate::request) headers: &'tokens proc_macro2::TokenStream,
}

pub(in crate::request) struct Output {
    pub(in crate::request) declaration: proc_macro2::TokenStream,
    pub(in crate::request) definition: proc_macro2::TokenStream,
    pub(in crate::request) reject: proc_macro2::TokenStream,
    pub(in crate::request) ty: proc_macro2::TokenStream,
    pub(in crate::request) start: proc_macro2::TokenStream,
}

fn finish(task: &Task<'_>) -> proc_macro2::TokenStream {
    let request = task.names.request;
    let fields = task.fields;
    let [authority, params, headers, len] = [
        "__sark_authority", "params", "headers", "__sark_body_len",
    ].map(local);
    let take = task.authority.map(|peer| quote::quote! {
        let #authority: #peer = self.authority;
    });
    let length = task.length.then(|| quote::quote!(let #len = self.body_len;));
    quote::quote! {
        let #params = self.params;
        let #headers = self.headers;
        #take
        #length
        #request { #(#fields,)* }
    }
}

use retain::Retain;
use crate::request::params;

pub(in crate::request) struct Task<'a> {
    pub(in crate::request) names: Names<'a>,
    pub(in crate::request) authority: Option<&'a syn::Type>,
    pub(in crate::request) params: &'a params::Expansion,
    pub(in crate::request) head: &'a proc_macro2::TokenStream,
    pub(in crate::request) fields: &'a [proc_macro2::TokenStream],
    pub(in crate::request) vis: &'a syn::Visibility,
    pub(in crate::request) length: bool,
}

impl Task<'_> {
    pub(super) fn own(&self) -> proc_macro2::TokenStream {
        let head = self.head;
        let [body, storage, len] = ["body", "__sark_body_storage", "__sark_body_len"].map(local);
        quote::quote! {
            #head
            let (#storage, #len) = #body.into_parts();
        }
    }

    pub(super) fn finish_input(&self) -> proc_macro2::TokenStream {
        let len = local("body_len");
        match self.length {
            true => quote::quote! {
                fn finish_input(&mut self, #len: ::core::primitive::usize) {
                    self.body_len = #len;
                }
            },
            false => proc_macro2::TokenStream::new(),
        }
    }

    pub(super) fn start(
        &self,
        paths: &Paths,
        own: &proc_macro2::TokenStream,
        body_error: proc_macro2::TokenStream,
        body_reject: proc_macro2::TokenStream,
        own_fields: proc_macro2::TokenStream,
        stream_fields: proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let builder = self.names.builder;
        let [authority, owned_authority, id, request, params, headers, len, error, body] = [
            "authority", "__sark_authority", "id", "request", "params",
            "headers", "__sark_body_len", "error", "body",
        ].map(local);
        let authority = self.authority.map(|peer| quote::quote! {
            authority: {
                let #authority: #peer = #owned_authority;
                #authority
            },
        });
        let error_type = &self.params.error;
        let head = self.head;
        let reject = &self.params.reject;
        let owned_length = self.length.then(|| quote::quote!(body_len: #len,));
        let stream_length = self.length.then(|| quote::quote!(body_len: 0,));
        let projected = quote::quote! {
            <Self::Head as #ns_core::request::raw::Projection<Self>>::Data<
                #ns_http::o3::buffer::storage::Shared
            >
        };
        quote::quote! {
            type Error<'d> = #ns_core::route::Input<
                #error_type, #body_error, #ns_http::o3::mem::rc::Error,
            >;

            fn reject<'d>(
                #error: <Self as #ns_core::route::Own>::Error<'d>,
            ) -> #ns_core::route::Reject {
                match #error {
                    #ns_core::route::Input::Params(#error) => #reject,
                    #ns_core::route::Input::Body(#error) => #body_reject,
                    #ns_core::route::Input::Retain(
                        #ns_http::o3::mem::rc::Error::Exhausted,
                    ) => #ns_core::route::Reject::Unavailable,
                }
            }

            fn start_task<'d>(
                #request: #projected,
                #id: #ns_http::request::Id<'d>,
                #body: #ns_core::body::Body<
                    #ns_http::o3::buffer::segments::Shape<
                        #ns_http::o3::buffer::resident::Shared<'d>
                    >
                >,
            ) -> ::core::result::Result<
                Self::TaskBuilder<'d>, <Self as #ns_core::route::Own>::Error<'d>,
            > {
                #own
                ::core::result::Result::Ok(#builder {
                    params: #params,
                    headers: #headers,
                    #authority
                    #owned_length
                    #own_fields
                })
            }

            fn start_stream<'d>(
                #request: #projected,
                #id: #ns_http::request::Id<'d>,
            ) -> ::core::result::Result<
                Self::TaskBuilder<'d>, <Self as #ns_core::route::Own>::Error<'d>,
            > {
                #head
                ::core::result::Result::Ok(#builder {
                    params: #params,
                    headers: #headers,
                    #authority
                    #stream_length
                    #stream_fields
                })
            }
        }
    }

    pub(in crate::request) fn build(self, paths: &Paths, source: &Source) -> Option<Output> {
        let builder = self.names.builder;
        let params = self.names.params;
        let headers = self.names.headers;
        let authority = self.authority.map(|peer| quote::quote!(authority: #peer,));
        let length = self.length.then(|| quote::quote!(body_len: ::core::primitive::usize,));
        let vis = self.vis;
        let mut output = match source {
            Source::Json(ty) => json::build(self, paths, ty),
            Source::Raw { segmented, .. } => Retain {
                task: self, segmented: *segmented,
            }.build(paths),
            Source::Discarded => self.discard(paths),
            Source::AsciiU64(_) => return None,
        };
        let fields = output.declaration;
        output.declaration = quote::quote! {
            #[doc(hidden)]
            #vis struct #builder<'d> {
                params: #params,
                headers: #headers,
                #authority
                #length
                #fields
            }
        };
        Some(output)
    }

    fn discard(self, paths: &Paths) -> Output {
        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let [error, body, len, released] =
            ["error", "body", "__sark_body_len", "__sark_released"].map(local);
        let ready = finish(&self);
        let finish_input = self.finish_input();
        let head = self.head;
        let own = quote::quote! {
            #head
            let #len = #body.len();
        };
        let start = self.start(
            paths,
            &own,
            quote::quote!(::core::convert::Infallible),
            quote::quote!(match #error {}),
            quote::quote!(marker: ::core::marker::PhantomData,),
            quote::quote!(marker: ::core::marker::PhantomData,),
        );
        let request = self.names.request;
        let builder = self.names.builder;
        Output {
            declaration: quote::quote! {
                marker: ::core::marker::PhantomData<fn(&'d ()) -> &'d ()>,
            },
            definition: quote::quote! {
                impl<'d> #ns_core::route::TaskBuild<'d> for #builder<'d> {
                    type Part = ();
                    type Output = #request<'d>;
                    type StepError = ::core::convert::Infallible;

                    fn reject(#error: Self::StepError) -> #ns_core::route::Reject {
                        match #error {}
                    }

                    #finish_input

                    fn poll(
                        &mut self,
                        _: ::core::num::NonZero<::core::primitive::usize>,
                        input: #ns_core::manifold::stream::Boundary,
                    ) -> #ns_core::body::Step<Self::Part, Self::StepError> {
                        let #released = #ns_core::body::credit::Amount::new(
                            0, #ns_http::o3::buffer::segments::Count::EMPTY,
                        );
                        match input {
                            #ns_core::manifold::stream::Boundary::More => {
                                #ns_core::body::Step::NeedInput { released: #released }
                            }
                            #ns_core::manifold::stream::Boundary::End => {
                                #ns_core::body::Step::Ready { output: (), released: #released }
                            }
                        }
                    }

                    fn finish(self, _: ()) -> Self::Output {
                        #ready
                    }
                }
            },
            reject: quote::quote!(match #error {}),
            ty: quote::quote!(#builder<'d>),
            start,
        }
    }
}
