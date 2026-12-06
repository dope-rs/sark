use crate::{macros::tokens::local, runtime::paths::Paths, types};

pub(super) mod task;

pub(super) enum Source {
    Discarded,
    Raw { ident: syn::Ident, segmented: bool },
    Json(proc_macro2::TokenStream),
    AsciiU64(syn::Ident),
}

pub(super) struct Plan {
    source: Source,
    pub(super) length: Option<syn::Ident>,
}

impl Plan {
    pub(super) fn scope(
        &mut self,
        request: &syn::Ident,
    ) -> Option<(syn::Ident, proc_macro2::TokenStream)> {
        let Source::Json(ty) = &mut self.source else {
            return None;
        };
        let name = quote::format_ident!("__{}Json", request);
        let decl = quote::quote!(type #name = #ty;);
        *ty = quote::quote!(#name);
        Some((name, decl))
    }

    pub(super) fn storage(
        &self,
        paths: &Paths,
        named: &mut syn::FieldsNamed,
        vis: &syn::Visibility,
        param: &syn::Ident,
    ) -> Option<(proc_macro2::TokenStream, proc_macro2::TokenStream)> {
        match &self.source {
            Source::Raw {
                segmented: split, ..
            } => {
                let http = &paths.http;
                let owned = if *split {
                    quote::quote!(::core::option::Option<#http::o3::buffer::segments::raw::Data<'d>>)
                } else {
                    quote::quote!(#http::request::Bytes<'d>)
                };
                Some((owned, quote::quote!(#param)))
            }
            Source::Json(ty) => {
                let json = &paths.json;
                named.named.push(syn::parse_quote!(#vis body: #param));
                Some((
                    quote::quote!(<#ty as #json::segment::IntoRequest>::Request<'d>),
                    quote::quote!(<#ty as #json::parsing::Request>::View<'req>),
                ))
            }
            Source::Discarded | Source::AsciiU64(_) => None,
        }
    }

    pub(super) fn from_attrs(attrs: &[syn::Attribute]) -> syn::Result<Self> {
        let mut json = None;
        for attr in attrs {
            if attr.path().is_ident("json_body") {
                if let Some(first) = &json {
                    let mut error = syn::Error::new_spanned(attr, "duplicate #[json_body(...)]");
                    error.combine(syn::Error::new_spanned(
                        first,
                        "first #[json_body(...)] declared here",
                    ));
                    return Err(error);
                }
                json = Some(quote::ToTokens::into_token_stream(
                    attr.parse_args::<syn::Type>()?,
                ));
            }
        }
        Ok(Self {
            source: json.map_or(Source::Discarded, Source::Json),
            length: None,
        })
    }

    pub(super) fn try_raw(
        self,
        param: &syn::Ident,
        ident: syn::Ident,
        ty: &mut syn::Type,
    ) -> syn::Result<Self> {
        let source = match self.source {
            Source::Discarded => {
                let view = types::View::new(ty);
                let split = view.is_named("Segments");
                if !split && !view.is_named("Shared") {
                    return Err(syn::Error::new_spanned(
                        ty,
                        "#[raw_body] field type must be owned::Segments or Shared",
                    ));
                }
                *ty = syn::parse_quote!(#param);
                Source::Raw {
                    ident,
                    segmented: split,
                }
            }
            Source::Raw { ident: first, .. } => {
                let mut error = syn::Error::new_spanned(ty, "duplicate #[raw_body]");
                error.combine(syn::Error::new_spanned(
                    first,
                    "first #[raw_body] declared here",
                ));
                return Err(error);
            }
            Source::Json(json) => {
                let mut error = syn::Error::new_spanned(
                    ty,
                    "#[json_body(...)] and #[raw_body] are mutually exclusive",
                );
                error.combine(syn::Error::new_spanned(
                    json,
                    "#[json_body(...)] declared here",
                ));
                return Err(error);
            }
            Source::AsciiU64(first) => {
                return Err(syn::Error::new_spanned(
                    first,
                    "#[ascii_u64_body] and #[raw_body] are mutually exclusive",
                ));
            }
        };
        Ok(Self {
            source,
            length: self.length,
        })
    }

    pub(super) fn try_u64(self, ident: syn::Ident, ty: &syn::Type) -> syn::Result<Self> {
        if !matches!(self.source, Source::Discarded) {
            return Err(syn::Error::new_spanned(
                ty,
                "request can contain only one body source",
            ));
        }
        if self.length.is_some() {
            return Err(syn::Error::new_spanned(
                ty,
                "#[ascii_u64_body] does not retain #[body_len]",
            ));
        }
        Ok(Self {
            source: Source::AsciiU64(ident),
            length: None,
        })
    }

    pub(super) fn try_len(self, ident: syn::Ident, ty: &syn::Type) -> syn::Result<Self> {
        if matches!(self.source, Source::AsciiU64(_)) {
            return Err(syn::Error::new_spanned(
                ty,
                "#[ascii_u64_body] does not retain #[body_len]",
            ));
        }
        if let Some(first) = self.length {
            let mut error = syn::Error::new_spanned(ty, "duplicate #[body_len]");
            error.combine(syn::Error::new_spanned(
                first,
                "first #[body_len] declared here",
            ));
            return Err(error);
        }
        if !types::View::new(ty).is_named("BodyLen") {
            return Err(syn::Error::new_spanned(
                ty,
                "#[body_len] field type must be request::BodyLen",
            ));
        }
        Ok(Self {
            source: self.source,
            length: Some(ident),
        })
    }

    pub(super) fn fields(
        &self,
        paths: &Paths,
        body: syn::Ident,
        len: proc_macro2::TokenStream,
    ) -> Vec<proc_macro2::TokenStream> {
        let ns_core = &paths.core;
        let mut fields = Vec::with_capacity(2);
        match &self.source {
            Source::Raw { ident, .. } | Source::AsciiU64(ident) => {
                fields.push(quote::quote!(#ident: #body));
            }
            Source::Json(_) => fields.push(quote::quote!(body: #body)),
            Source::Discarded => {}
        }
        if let Some(ident) = &self.length {
            fields.push(quote::quote!(#ident: #ns_core::request::BodyLen::new(#len)));
        }
        fields
    }

    pub(super) fn task(&self, paths: &Paths) -> proc_macro2::TokenStream {
        let ns_core = &paths.core;
        match &self.source {
            Source::Raw {
                segmented: true, ..
            } => quote::quote!(#ns_core::body::Segmented),
            Source::Json(_)
            | Source::Raw {
                segmented: false, ..
            } => {
                quote::quote!(#ns_core::body::Contiguous)
            }
            Source::Discarded => quote::quote!(()),
            Source::AsciiU64(_) => quote::quote!(#ns_core::body::AsciiU64),
        }
    }

    pub(super) fn project(
        &self,
        paths: &Paths,
        path_err: &proc_macro2::TokenStream,
        input: &syn::Ident,
        [body, value, ranges]: [&syn::Ident; 3],
        loan: &syn::Lifetime,
        fields: &mut Vec<proc_macro2::TokenStream>,
    ) -> (
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
    ) {
        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let ns_json = &paths.json;
        let parsed = local("__sark_parsed_body");
        let len = local("__sark_body_len");
        let bytes = local("__sark_body_bytes");
        let has_len = self.length.is_some();
        let (params, input_ty, bounds, error, read) = match &self.source {
            Source::Json(ty) => {
                let length = has_len.then(|| quote::quote!(let #len = #bytes.len();));
                (
                    quote::quote!(#loan, #value: ::core::convert::AsRef<[u8]>,),
                    quote::quote!(&#loan mut #value),
                    proc_macro2::TokenStream::new(),
                    quote::quote!(#ns_json::parsing::Error<'req>),
                    quote::quote! {
                        let #bytes: &'body [u8] =
                            <#value as ::core::convert::AsRef<[u8]>>::as_ref(#input);
                        #length
                        let #parsed = <#ty as #ns_json::parsing::Request>::decode(#bytes)
                            .map_err(#ns_core::route::Input::Body)?;
                    },
                )
            }
            Source::Raw { .. } => {
                let length = has_len.then(|| quote::quote! {
                    let #len = <#body as #ns_http::payload::response::Body<'d, #ranges>>::len(&#input);
                });
                (
                    quote::quote!(#body,),
                    quote::quote!(#body),
                    quote::quote!(#body: #ns_core::body::Policy<'d, #ranges>,),
                    quote::quote!(::core::convert::Infallible),
                    quote::quote!(#length let #parsed = #input;),
                )
            }
            Source::AsciiU64(_) => (
                quote::quote!(#loan,),
                quote::quote!(&#loan mut ::core::result::Result<u64, #ns_http::field::text::IntError>),
                proc_macro2::TokenStream::new(),
                quote::quote!(::core::convert::Infallible),
                quote::quote!(let #parsed = *#input;),
            ),
            Source::Discarded => {
                let param = (!has_len).then(|| quote::quote!(#value,));
                let value = if has_len {
                    quote::quote!(#ns_core::body::Len)
                } else {
                    quote::quote!(#value)
                };
                let length = has_len.then(|| quote::quote!(let #len = #input.len();));
                (
                    quote::quote!(#loan, #param),
                    quote::quote!(&#loan mut #value),
                    proc_macro2::TokenStream::new(),
                    quote::quote!(::core::convert::Infallible),
                    quote::quote!(#length),
                )
            }
        };
        fields.extend(self.fields(paths, parsed, quote::quote!(#len)));
        (
            quote::quote!(#ns_core::route::Input<#path_err, #error>),
            read,
            params,
            input_ty,
            bounds,
        )
    }
}
