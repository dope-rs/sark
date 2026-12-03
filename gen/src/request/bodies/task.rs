use crate::{
    macros::tokens::local,
    request::{
        bodies::{Plan, Source},
        params,
    },
    runtime::paths::Paths,
};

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
    pub(in crate::request) body: &'a Plan,
    pub(in crate::request) head: &'a proc_macro2::TokenStream,
    pub(in crate::request) fields: &'a [proc_macro2::TokenStream],
}

impl Task<'_> {
    pub(in crate::request) fn build(
        self,
        paths: &Paths,
        inline: &syn::Ident,
        ranges: &syn::Ident,
    ) -> Option<Output> {
        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let ns_json = &paths.json;
        let source = &self.body.source;
        let request = self.names.request;
        let param_ty = self.names.params;
        let heads_ty = self.names.headers;
        let error_ty = &self.params.error;
        let on_error = &self.params.reject;
        let head = self.head;
        let fields = self.fields;
        let [input, id, params, headers, auth, len, value, error, parts] = [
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
        let [owner, part, account] = ["__sark_body", "__sark_part", "__SarkAccount"].map(local);
        let auth_ty = self.authority.map(|ty| quote::quote!(#ty,));
        let auth_val = self.authority.map(|_| quote::quote!(#auth,));
        let (codec, reject) = match source {
            Source::Discarded => (quote::quote!(()), quote::quote!(match #error {})),
            Source::Raw {
                segmented: split, ..
            } => (
                if *split {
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
                    as #ns_core::body::flow::raw::Codec<'req>
                >::reject(&#error)),
            ),
            Source::AsciiU64(_) => return None,
        };
        let length = self
            .body
            .length
            .is_some()
            .then(|| quote::quote!(let #len = #owner.len();));
        let finish = if matches!(source, Source::Discarded) {
            quote::quote!(drop(#owner);)
        } else {
            quote::quote! {
                let #value = <Self::Codec as #ns_core::body::flow::raw::Codec<'d>>::finish::<
                    #inline, #ranges, #account,
                >(#owner, #part);
            }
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
                    <#codec as #ns_core::body::flow::raw::Codec<'d>>::Output<#inline, #ranges>>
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
                type Fields = (#param_ty, #heads_ty, #auth_ty);
                type Codec = #codec;
                type Error = #ns_core::route::Input<
                    #error_ty, ::core::convert::Infallible, #ns_http::o3::mem::rc::Error,
                >;

                fn fields(
                    #input: <Self::Head as #ns_core::request::Projection<Self>>::Data<
                        #ns_http::o3::buffer::storage::Shared
                    >,
                    #id: #ns_http::request::Id<'d>,
                ) -> ::core::result::Result<Self::Fields, <Self as #ns_core::route::Own<'d, #inline, #ranges>>::Error> {
                    #head
                    ::core::result::Result::Ok((#params, #headers, #auth_val))
                }

                fn finish<#account: Copy>(
                    #parts: Self::Fields,
                    #owner: #ns_http::o3::mem::slot::Occupied<'_,
                        #ns_core::body::flow::raw::Receiver<'d, Self::Codec, #inline, #ranges,
                            #ns_core::body::admit::Finished, #account>>,
                    #part: <Self::Codec as #ns_core::body::flow::raw::Codec<'d>>::Part,
                    #id: #ns_http::request::Id<'d>,
                ) -> Self::Ready {
                    #length
                    #finish
                    let (#params, #headers, #auth_val) = #parts;
                    #body
                    #request { #(#fields,)* }
                }

                fn reject(#error: <Self as #ns_core::route::Own<'d, #inline, #ranges>>::Error) -> #ns_core::route::Reject {
                    match #error {
                        #ns_core::route::Input::Params(#error) => #on_error,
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
