use crate::{macros::tokens::local, request::fields, types};

pub(super) struct Expansion {
    pub(super) declaration: proc_macro2::TokenStream,
    pub(super) schema: proc_macro2::TokenStream,
    pub(super) error: proc_macro2::TokenStream,
    pub(super) start: proc_macro2::TokenStream,
    pub(super) reject: proc_macro2::TokenStream,
    pub(super) view: proc_macro2::TokenStream,
}

impl Expansion {
    pub(super) fn try_new(
        decl: &fields::Declaration<'_>,
        fields: &[(&fields::Path, types::ValueKind)],
        inner: &syn::Ident,
        views: &mut Vec<proc_macro2::TokenStream>,
    ) -> syn::Result<Self> {
        let fields::Declaration {
            paths,
            vis,
            schema,
            symbols,
        } = *decl;
        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let [v_params, v_err, v_rqst] = ["params", "error", "request"].map(local);
        if fields.is_empty() {
            return Ok(Self {
                declaration: proc_macro2::TokenStream::new(),
                schema: quote::quote!(
                    type RawParams = ();
                ),
                error: quote::quote!(::core::convert::Infallible),
                start: quote::quote!(let #v_params = ();),
                reject: quote::quote!(match #v_err {}),
                view: proc_macro2::TokenStream::new(),
            });
        }
        let req = symbols.ident("req");
        let marker = symbols.ident("__sark_m");
        let names: Vec<&syn::Ident> = fields.iter().map(|entry| &entry.0.ident).collect();
        let locals: Vec<_> = (0..names.len())
            .map(|index| symbols.ident(&format!("__sark_path{index}")))
            .collect();
        let keys: Vec<syn::LitByteStr> = fields
            .iter()
            .map(|(field, _kind)| syn::LitByteStr::new(field.path.as_bytes(), field.ident.span()))
            .collect();
        let modes: Vec<syn::Type> = fields
            .iter()
            .map(|entry| types::retained(&entry.0.ty, paths))
            .collect();
        let count = fields.len();
        let mut values = Vec::with_capacity(count);
        let mut owned = Vec::with_capacity(count);
        let mut fallible = false;
        for (idx, (field, kind)) in fields.iter().enumerate() {
            let path = quote::quote!(#ns_core::request::frame::capture::Path::at::<#idx>(#req));
            match kind {
                types::ValueKind::Bytes => {
                    values.push(quote::quote!(#path.get()));
                    owned.push(
                        quote::quote!(#path.try_get().map_err(#ns_core::route::Input::Retain)?),
                    );
                }
                types::ValueKind::Usize => {
                    fallible = true;
                    let cause = local("cause");
                    let slot = quote::format_ident!("Path{idx}");
                    let parse = quote::quote! {
                        #path.try_parse()
                        .map_err(|#cause| #ns_core::route::Error::Path {
                            field: <<#schema<'static> as #ns_core::route::Fields>::Identity>::#slot,
                            cause: #cause,
                        }).map_err(#ns_core::route::Input::Params)?
                    };
                    values.push(parse.clone());
                    owned.push(parse);
                }
                _ => {
                    return Err(syn::Error::new_spanned(
                        &field.ty,
                        "path fields require Shared or usize",
                    ));
                }
            }
        }
        views.extend(
            names
                .iter()
                .zip(&locals)
                .map(|(name, value)| quote::quote!(#name: #value)),
        );
        let view = quote::quote! {
            #( let #locals = #values; )*
        };
        let start = quote::quote! {
            let #v_params = {
                let #req = &#v_rqst;
                #inner::<'d> {
                    #( #names: #owned, )*
                    #marker: ::core::marker::PhantomData,
                }
            };
        };
        let (error, reject) = if fallible {
            (
                quote::quote!(<#schema<'static> as #ns_http::request::Fields>::Error),
                quote::quote!(#v_err.reject()),
            )
        } else {
            (
                quote::quote!(::core::convert::Infallible),
                quote::quote!(match #v_err {}),
            )
        };
        let output = quote::quote! {
            #vis struct #inner<'d> {
                #( pub #names: #modes, )*
                #[doc(hidden)]
                pub #marker: ::core::marker::PhantomData<fn(&'d ()) -> &'d ()>,
            }
        };
        let schema = quote::quote! {
            type RawParams = #ns_core::route::Captures<Self, #count>;
            const PATH_NAMES: &'static [&'static [::core::primitive::u8]] = &[ #( #keys, )* ];
        };
        Ok(Self {
            declaration: output,
            schema,
            error,
            start,
            reject,
            view,
        })
    }
}
