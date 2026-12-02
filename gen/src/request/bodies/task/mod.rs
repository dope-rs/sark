use super::Source;
use crate::{macros::tokens::local, request::params, runtime::paths::Paths};

pub(in crate::request) struct Names<'tokens> {
    pub(in crate::request) request: &'tokens syn::Ident,
    pub(in crate::request) params: &'tokens proc_macro2::TokenStream,
    pub(in crate::request) headers: &'tokens proc_macro2::TokenStream,
}

pub(in crate::request) struct Output {
    pub(in crate::request) own: proc_macro2::TokenStream,
    pub(in crate::request) reject: proc_macro2::TokenStream,
    pub(in crate::request) ready: proc_macro2::TokenStream,
}

pub(in crate::request) struct Task<'a> {
    pub(in crate::request) names: Names<'a>,
    pub(in crate::request) authority: Option<&'a syn::Type>,
    pub(in crate::request) params: &'a params::Expansion,
    pub(in crate::request) head: &'a proc_macro2::TokenStream,
    pub(in crate::request) fields: &'a [proc_macro2::TokenStream],
}

impl Task<'_> {
    pub(in crate::request) fn build(
        self,
        paths: &Paths,
        source: &Source,
        inline: &syn::Ident,
        ranges: &syn::Ident,
    ) -> Option<Output> {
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
        let [
            input,
            id,
            params,
            headers,
            authority,
            len,
            value,
            error,
            parts,
        ] = [
            "request",
            "id",
            "params",
            "headers",
            "__sark_authority",
            "__sark_body_len",
            "__sark_task_body",
            "error",
            "__sark_fields",
        ]
        .map(local);
        let authority_type = self.authority.map(|ty| quote::quote!(#ty,));
        let authority_value = self.authority.map(|_| quote::quote!(#authority,));
        let (codec, reject) = match source {
            Source::Discarded => (quote::quote!(()), quote::quote!(match #error {})),
            Source::Raw { segmented, .. } => (
                if *segmented {
                    quote::quote!(#ns_core::body::Segmented)
                } else {
                    quote::quote!(#ns_core::body::Contiguous)
                },
                quote::quote!(match #error {}),
            ),
            Source::Json(ty) => (
                quote::quote!(#ns_json::segment::Decoder<'d,
                    <#ty as #ns_json::segment::IntoRequest>::Request<'d>,
                    #ns_http::request::Id<'d>>),
                quote::quote!(<
                    #ns_json::segment::Decoder<'req,
                        <#ty as #ns_json::segment::IntoRequest>::Request<'req>,
                        #ns_http::request::Id<'req>>
                    as #ns_core::body::Codec<'req>
                >::reject(&#error)),
            ),
            Source::AsciiU64(_) => return None,
        };
        let value_parameter = if matches!(source, Source::Discarded) {
            quote::quote!(_)
        } else {
            quote::quote!(#value)
        };
        let ready = match source {
            Source::Discarded => quote::quote!(#request<'d>),
            Source::Raw {
                segmented: false, ..
            } => quote::quote!(
                #request<'d, #ns_http::request::Bytes<'d>, #ns_http::request::Bytes<'d>>
            ),
            Source::Raw {
                segmented: true, ..
            }
            | Source::Json(_) => quote::quote!(
                #request<'d, #ns_http::request::Bytes<'d>,
                    <#codec as #ns_core::body::Codec<'d>>::Output<#inline, #ranges>>
            ),
            Source::AsciiU64(_) => return None,
        };
        let body = matches!(
            source,
            Source::Raw {
                segmented: false,
                ..
            }
        )
        .then(|| quote::quote!(let #value = #ns_http::request::Bytes::new(#id, #value);));
        let own = quote::quote! {
                type Fields = (#params_type, #headers_type, #authority_type);
                type Codec = #codec;
                type Error = #ns_core::route::Input<
                    #param_error, ::core::convert::Infallible, #ns_http::o3::mem::rc::Error,
                >;

                fn fields(
                    #input: <Self::Head as #ns_core::request::raw::Projection<Self>>::Data<
                        #ns_http::o3::buffer::storage::Shared
                    >,
                    #id: #ns_http::request::Id<'d>,
                ) -> ::core::result::Result<Self::Fields, <Self as #ns_core::route::Own<'d, #inline, #ranges>>::Error> {
                    #head
                    ::core::result::Result::Ok((#params, #headers, #authority_value))
                }

                fn finish(
                    #parts: Self::Fields,
                    #value_parameter: <Self::Codec as #ns_core::body::Codec<'d>>::Output<#inline, #ranges>,
                    #len: ::core::primitive::usize,
                    #id: #ns_http::request::Id<'d>,
                ) -> Self::Ready {
                    let (#params, #headers, #authority_value) = #parts;
                    #body
                    #request { #(#fields,)* }
                }

                fn reject(#error: <Self as #ns_core::route::Own<'d, #inline, #ranges>>::Error) -> #ns_core::route::Reject {
                    match #error {
                        #ns_core::route::Input::Params(#error) => #param_reject,
                        #ns_core::route::Input::Body(#error) => match #error {},
                        #ns_core::route::Input::Retain(
                            #ns_http::o3::mem::rc::Error::Exhausted,
                        ) => #ns_core::route::Reject::Unavailable,
                    }
                }
        };
        Some(Output { own, reject, ready })
    }
}
