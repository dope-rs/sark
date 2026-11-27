use crate::{macros::tokens::local, request::params, runtime::paths::Paths};
use super::Source;

pub(in crate::request) struct Names<'tokens> {
    pub(in crate::request) request: &'tokens syn::Ident,
    pub(in crate::request) params: &'tokens proc_macro2::TokenStream,
    pub(in crate::request) headers: &'tokens proc_macro2::TokenStream,
}

pub(in crate::request) struct Output {
    pub(in crate::request) own: proc_macro2::TokenStream,
    pub(in crate::request) reject: proc_macro2::TokenStream,
}

pub(in crate::request) struct Task<'a> {
    pub(in crate::request) names: Names<'a>,
    pub(in crate::request) authority: Option<&'a syn::Type>,
    pub(in crate::request) params: &'a params::Expansion,
    pub(in crate::request) head: &'a proc_macro2::TokenStream,
    pub(in crate::request) fields: &'a [proc_macro2::TokenStream],
}

impl Task<'_> {
    pub(in crate::request) fn build(self, paths: &Paths, source: &Source) -> Option<Output> {
        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let ns_json = &paths.json;
        let request = self.names.request;
        let params_type = self.names.params;
        let headers_type = self.names.headers;
        let param_error = &self.params.error;
        let param_reject = &self.params.reject;
        let head = self.head;
        let fields = self.fields;
        let [input, id, params, headers, authority, len, value, error, parts] = [
            "request", "id", "params", "headers", "__sark_authority",
            "__sark_body_len", "__sark_task_body", "error", "__sark_fields",
        ].map(local);
        let authority_type = self.authority.map(|ty| quote::quote!(#ty,));
        let authority_value = self.authority.map(|_| quote::quote!(#authority,));
        let (codec, body, reject) = match source {
            Source::Discarded => (
                quote::quote!(()), quote::quote!(),
                quote::quote!(match #error {}),
            ),
            Source::Raw { segmented, .. } => {
                let (codec, body) = if *segmented {
                    (
                        quote::quote!(#ns_core::body::Segmented),
                        quote::quote!(#ns_http::request::Segments::new(#id, #value)),
                    )
                } else {
                    (
                        quote::quote!(#ns_core::body::Contiguous),
                        quote::quote!(#ns_http::request::Bytes::new(#id, #value)),
                    )
                };
                (codec, body, quote::quote!(match #error {}))
            }
            Source::Json(ty) => (
                quote::quote!(#ns_json::segment::Decoder<'d,
                    <#ty as #ns_json::segment::IntoRequest>::Request<'d>,
                    #ns_http::request::Id<'d>>),
                quote::quote!(#value),
                quote::quote!(<
                    #ns_json::segment::Decoder<'req,
                        <#ty as #ns_json::segment::IntoRequest>::Request<'req>,
                        #ns_http::request::Id<'req>>
                    as #ns_core::body::Codec<'req>
                >::reject(&#error)),
            ),
            Source::AsciiU64(_) => return None,
        };
        let (value_parameter, body) = if matches!(source, Source::Discarded) {
            (quote::quote!(_), quote::quote!())
        } else {
            (quote::quote!(#value), quote::quote!(let #value = #body;))
        };
        Some(Output {
            own: quote::quote! {
                type Fields<'d> = (#params_type, #headers_type, #authority_type);
                type Codec<'d> = #codec;
                type Error<'d> = #ns_core::route::Input<
                    #param_error, ::core::convert::Infallible, #ns_http::o3::mem::rc::Error,
                >;

                fn fields<'d>(
                    #input: <Self::Head as #ns_core::request::raw::Projection<Self>>::Data<
                        #ns_http::o3::buffer::storage::Shared
                    >,
                    #id: #ns_http::request::Id<'d>,
                ) -> ::core::result::Result<Self::Fields<'d>, <Self as #ns_core::route::Own>::Error<'d>> {
                    #head
                    ::core::result::Result::Ok((#params, #headers, #authority_value))
                }

                fn finish<'d>(
                    #parts: Self::Fields<'d>,
                    #value_parameter: <Self::Codec<'d> as #ns_core::body::Codec<'d>>::Output,
                    #len: ::core::primitive::usize,
                    #id: #ns_http::request::Id<'d>,
                ) -> Self::Ready<'d> {
                    let (#params, #headers, #authority_value) = #parts;
                    #body
                    #request { #(#fields,)* }
                }

                fn reject<'d>(#error: <Self as #ns_core::route::Own>::Error<'d>) -> #ns_core::route::Reject {
                    match #error {
                        #ns_core::route::Input::Params(#error) => #param_reject,
                        #ns_core::route::Input::Body(#error) => match #error {},
                        #ns_core::route::Input::Retain(
                            #ns_http::o3::mem::rc::Error::Exhausted,
                        ) => #ns_core::route::Reject::Unavailable,
                    }
                }
            },
            reject,
        })
    }
}
