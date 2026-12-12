use crate::{
    macros::tokens::local,
    runtime::paths::Paths,
    types::{self, lengths},
};

pub(crate) fn emit_query(
    paths: &Paths,
    kind: types::ValueKind,
    field: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let ns_core = &paths.core;
    let [input, span, cause] = ["field", "span", "cause"].map(local);
    match kind {
        types::ValueKind::Bytes => {
            let entry = local("entry");
            quote::quote! {{
                let #entry = #input.read();
                let #span = #entry.try_span()
                    .map_err(|#cause| #ns_core::route::Error::Query {
                        field: #field,
                        cause: #ns_core::request::field::Error::Span(#cause),
                    })?;
                ::core::option::Option::Some(#span)
            }}
        }
        _ => {
            let check = matches!(kind, types::ValueKind::Query);
            quote::quote! {{
                ::core::option::Option::Some(
                    #ns_core::request::field::Value::take_query::<#check, _, _, _>(#input)
                        .map_err(|#cause| #ns_core::route::Error::Query {
                            field: #field,
                            cause: #cause,
                        })?,
                )
            }}
        }
    }
}

pub(super) struct FieldSpec {
    pub(super) slot: u16,
    pub(super) variant: proc_macro2::Ident,
    pub(super) ident: proc_macro2::Ident,
    pub(super) bytes: Vec<u8>,
    pub(super) span: proc_macro2::Span,
    pub(super) kind: types::ValueKind,
}

pub(crate) struct FieldPlan {
    entries: Vec<FieldSpec>,
}

impl FieldPlan {
    pub(crate) fn collect<'a>(
        entries: impl IntoIterator<Item = (&'a proc_macro2::Ident, &'a syn::LitStr, types::ValueKind)>,
    ) -> syn::Result<Self> {
        let entries = entries
            .into_iter()
            .enumerate()
            .map(|(idx, (ident, name, kind))| {
                let slot = match u16::try_from(idx) {
                    Ok(slot) => slot,
                    Err(error) => return Err(syn::Error::new_spanned(ident, error)),
                };
                Ok(FieldSpec {
                    slot,
                    variant: quote::format_ident!("S{}", idx),
                    ident: ident.clone(),
                    bytes: name.value().into_bytes(),
                    span: name.span(),
                    kind,
                })
            })
            .collect::<syn::Result<_>>()?;
        Ok(Self { entries })
    }

    pub(super) fn entries(&self) -> &[FieldSpec] {
        &self.entries
    }

    pub(crate) fn slots(
        &self,
        paths: &Paths,
        vis: &syn::Visibility,
        kind: &proc_macro2::Ident,
        identity: &proc_macro2::Ident,
    ) -> (
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
    ) {
        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let [v_tag, v_name, v_heads, v_slot, v_value, v_span, v_cause] =
            ["tag", "name", "headers", "slot", "value", "span", "cause"].map(local);
        let variants: Vec<_> = self.entries.iter().map(|field| &field.variant).collect();
        let indices: Vec<_> = self
            .entries
            .iter()
            .map(|field| u32::from(field.slot))
            .collect();
        let admitted = self.entries.last().map(|field| {
            let index = u32::from(field.slot);
            quote::quote_spanned! {field.ident.span()=>
                const _: #ns_http::field::metadata::section::storage::Slot =
                    #ns_http::field::metadata::section::storage::Slot::exact::<#index>();
            }
        });
        let decl = quote::quote! {
            #admitted
            #[repr(u16)]
            #[derive(::core::clone::Clone, ::core::marker::Copy)]
            #vis enum #kind { #( #variants, )* }
        };
        let def = quote::quote! {
            impl #ns_http::request::Slot for #kind {
                fn into_tag(self) -> #ns_http::field::metadata::section::storage::Slot {
                    match self {
                        #( Self::#variants =>
                            #ns_http::field::metadata::section::storage::Slot::exact::<#indices>(), )*
                    }
                }

                fn from_tag(
                    #v_tag: #ns_http::field::metadata::section::storage::Slot,
                ) -> ::core::result::Result<
                    Self,
                    #ns_http::request::Tag,
                > {
                    match #v_tag.get() {
                        #( #indices => ::core::result::Result::Ok(Self::#variants), )*
                        _ => ::core::result::Result::Err(#ns_http::request::Tag::new(#v_tag.get() as ::core::primitive::u16)),
                    }
                }
            }
        };
        let raw_arms = self.header_arms(kind, true);
        let raw = quote::quote! {
            match #v_name.len() {
                #( #raw_arms )*
                _ => {}
            }
            ::core::option::Option::None
        };
        let buf_arms = self.header_arms(kind, false);
        let span = quote::quote! {
            match #v_name.len() {
                #( #buf_arms )*
                _ => {}
            }
            ::core::option::Option::None
        };
        let encoding = local("encoding");
        let mut admit = false;
        let sets: Vec<_> = self
            .entries
            .iter()
            .map(|spec| {
                let slot = &spec.variant;
                let ident = &spec.ident;
                let field = quote::format_ident!("Header{}", spec.slot);
                let parsed = match spec.kind {
                    types::ValueKind::Bytes => quote::quote!(#v_span),
                    types::ValueKind::Encoding => {
                        admit = true;
                        return quote::quote! { #kind::#slot => {
                            let #encoding = match #encoding {
                                ::core::option::Option::Some(#encoding) => #encoding,
                                ::core::option::Option::None => #ns_http::field::head::Qualities::try_parse(#v_value)
                                    .map_err(|#v_cause| #ns_core::route::Error::Header {
                                        field: #identity::#field,
                                        cause: #ns_core::request::field::Error::AcceptEncoding(#v_cause),
                                    })?,
                            };
                            match &mut #v_heads.#ident {
                                ::core::option::Option::Some(#v_value) => #v_value.append(#encoding),
                                ::core::option::Option::None => #v_heads.#ident = ::core::option::Option::Some(#encoding),
                            }
                        }};
                    }
                    types::ValueKind::U8 | types::ValueKind::U16
                    | types::ValueKind::Usize | types::ValueKind::U64 | types::ValueKind::Bool => {
                        quote::quote! {
                            #ns_core::request::field::Value::parse(#v_value, #v_span.start()..#v_span.end())
                                .map_err(|#v_cause| #ns_core::route::Error::Header {
                                    field: #identity::#field,
                                    cause: #v_cause,
                                })?
                        }
                    }
                    types::ValueKind::Query => unreachable!("query"),
                };
                quote::quote! { #kind::#slot => {
                    if #v_heads.#ident.is_none() {
                        #v_heads.#ident = ::core::option::Option::Some(#parsed);
                    }
                } }
            })
            .collect();
        let quality = if admit {
            quote::quote!(#encoding)
        } else {
            quote::quote!(_)
        };
        let set = quote::quote! {
            const ENCODING: ::core::primitive::bool = #admit;

            fn set(
                #v_heads: &mut Self::RawHeaders,
                #v_slot: Self::Header,
                #v_value: &[::core::primitive::u8],
                #v_span: #ns_http::request::span::Span,
                #quality: ::core::option::Option<#ns_http::field::head::Qualities>,
            ) -> ::core::result::Result<(), Self::Error> {
                match #v_slot { #( #sets, )* }
                ::core::result::Result::Ok(())
            }
        };
        (decl, def, raw, span, set)
    }

    fn header_arms(&self, kind: &proc_macro2::Ident, fold: bool) -> Vec<proc_macro2::TokenStream> {
        let name = local("name");
        lengths::LengthArms::collect(self.entries.iter().map(|field| {
            let var = &field.variant;
            let bytes = &field.bytes;
            let lit = syn::LitByteStr::new(bytes.as_slice(), proc_macro2::Span::call_site());
            let cond = if fold {
                quote::quote! { #name.as_ref().eq_ignore_ascii_case(#lit) }
            } else {
                quote::quote! { #name.eq_ascii(#lit) }
            };
            (
                bytes.len(),
                quote::quote! { if #cond { return ::core::option::Option::Some(#kind::#var); } },
            )
        }))
        .emit()
    }
}
