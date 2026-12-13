use crate::{macros::tokens::local, request::fields, runtime::paths::Paths, types};
use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use std::{fmt::Display, str::FromStr};

fn defaults(
    paths: &Paths,
    kind: types::ValueKind,
    default: &syn::LitStr,
    req: &syn::Ident,
) -> syn::Result<[TokenStream; 2]> {
    let value = match kind {
        types::ValueKind::Bytes => {
            let ns_core = &paths.core;
            let bytes = syn::LitByteStr::new(default.value().as_bytes(), default.span());
            return Ok([
                quote::quote!(&#bytes[..]),
                quote::quote! {
                    #ns_core::request::Bytes::new(
                        #req.owner().id(),
                        #ns_core::o3::buffer::storage::Shared::<#ns_core::o3::buffer::resident::State<'_>>::from(&#bytes[..])
                    )
                },
            ]);
        }
        types::ValueKind::U8 => integer::<u8>(default, "u8")?,
        types::ValueKind::U16 => integer::<u16>(default, "u16")?,
        types::ValueKind::Usize => integer::<usize>(default, "usize")?,
        types::ValueKind::U64 => integer::<u64>(default, "u64")?,
        types::ValueKind::Encoding => {
            return Err(syn::Error::new_spanned(
                default,
                "a Qualities header cannot declare a default",
            ));
        }
        types::ValueKind::Bool => {
            use syn::LitBool;
            let raw = default.value();
            let b = if raw == "true" {
                true
            } else if raw == "false" {
                false
            } else {
                return Err(syn::Error::new_spanned(
                    default,
                    format!("invalid bool default `{raw}`; expected `true` or `false`"),
                ));
            };
            let lit = LitBool::new(b, default.span());
            quote::quote! { #lit }
        }
    };
    Ok([value.clone(), value])
}

fn integer<T>(default: &syn::LitStr, suffix: &str) -> syn::Result<TokenStream>
where
    T: FromStr + Display,
    T::Err: Display,
{
    let value = default
        .value()
        .parse::<T>()
        .map_err(|error| syn::Error::new_spanned(default, error))?;
    let literal = syn::LitInt::new(&format!("{value}{suffix}"), default.span());
    Ok(quote!(#literal))
}

fn field(
    paths: &Paths,
    spec: &fields::Field,
    kind: types::ValueKind,
    slot: usize,
    ident: &proc_macro2::Ident,
    req: &syn::Ident,
) -> syn::Result<[proc_macro2::TokenStream; 2]> {
    let reads = match kind {
        types::ValueKind::Bytes => {
            let ns_core = &paths.core;
            let read = quote!(#req.field::<#slot>());
            [
                read.clone(),
                quote!(#read.map_err(#ns_core::route::Input::Retain)?),
            ]
        }
        _ => [quote!(#ident), quote!(#ident)],
    };
    if types::View::new(&spec.ty).is_optional() {
        return Ok(reads);
    }
    let default = spec.default.as_ref().ok_or_else(|| {
        let message = match kind {
            types::ValueKind::Bytes => {
                "non-Option request header/query Shared fields require default = \"...\""
            }
            _ => "non-Option request header/query typed fields require default = \"...\"",
        };
        syn::Error::new_spanned(&spec.ty, message)
    })?;
    let [view, own] = defaults(paths, kind, default, req)?;
    let [borrowed, retained] = reads;
    let value = local("value");
    Ok([(borrowed, view), (retained, own)].map(|(read, fallback)| {
        quote! {
            match #read {
                ::core::option::Option::Some(#value) => #value,
                ::core::option::Option::None => #fallback,
            }
        }
    }))
}

pub(super) struct Binding {
    pub(super) declaration: TokenStream,
    pub(super) width: usize,
    pub(super) layout: Option<TokenStream>,
    pub(super) view: TokenStream,
    pub(super) headers: Vec<types::ValueKind>,
    pub(super) queries: Vec<Option<types::ValueKind>>,
    pub(super) scalar: TokenStream,
    pub(super) capture: Option<TokenStream>,
}

pub(super) fn build(
    decl: &fields::Declaration<'_>,
    inner: &syn::Ident,
    raw: &syn::Ident,
    fields: &fields::Fields,
    ordered: bool,
    members: &mut Vec<TokenStream>,
) -> syn::Result<Binding> {
    let fields::Declaration {
        paths,
        vis,
        symbols,
        ..
    } = *decl;
    let ordered = ordered && !fields.queries.is_empty();
    let entries = fields.headers.iter().chain(&fields.queries);
    let ns_core = &paths.core;
    let req = symbols.ident("req");
    let query = symbols.ident("__query");
    let names: Vec<&syn::Ident> = entries.clone().map(|field| &field.ident).collect();
    let head = fields.peer.is_some() || !fields.paths.is_empty();
    let first = 2 - usize::from(fields.peer.is_some());
    if names.is_empty() {
        return Ok(Binding {
            declaration: TokenStream::new(),
            width: first,
            layout: None,
            view: TokenStream::new(),
            headers: Vec::new(),
            queries: Vec::new(),
            scalar: (!head).into_token_stream(),
            capture: head.then(|| quote!(())),
        });
    }
    let locals: Vec<_> = (0..names.len())
        .map(|index| symbols.ident(&format!("__sark_field{index}")))
        .collect();
    let headers = fields
        .headers
        .iter()
        .map(|field| types::View::new(&field.ty).kind())
        .collect::<syn::Result<Vec<_>>>()?;
    let queries = fields
        .queries
        .iter()
        .map(|field| {
            let view = types::View::new(&field.ty);
            if field.default.is_none()
                && let Some(inner) = view.option()
            {
                return Ok(types::View::new(inner).builtin());
            }
            view.kind().map(Some)
        })
        .collect::<syn::Result<Vec<_>>>()?;
    let state = if ordered {
        quote::quote! { #query: ::core::primitive::u8, }
    } else {
        quote::quote! {}
    };
    let kinds = headers
        .iter()
        .copied()
        .map(Some)
        .chain(queries.iter().copied());
    let mut storage = TokenStream::new();
    let mut views = Vec::with_capacity(names.len());
    let mut owned = Vec::with_capacity(names.len());
    let mut spans = Vec::new();
    let mut scalars = Vec::new();
    for ((spec, kind), local) in entries.clone().zip(kinds).zip(&locals) {
        let (ty, [view, own]) = match kind {
            Some(kind) => (
                types::View::new(&spec.ty).raw(paths, kind),
                field(paths, spec, kind, first + spans.len(), local, &req)?,
            ),
            None => (spec.ty.clone(), [quote!(#local), quote!(#local)]),
        };
        let name = &spec.ident;
        storage.extend(quote!(#name: #ty,));
        if matches!(kind, Some(types::ValueKind::Bytes)) {
            spans.push(local);
        } else {
            scalars.push((local, ty));
        }
        views.push(view);
        owned.push(own);
    }
    members.extend(
        names
            .iter()
            .zip(&locals)
            .map(|(name, value)| quote::quote!(#name: #value)),
    );
    let modes = entries
        .clone()
        .map(|field| types::retained(&field.ty, paths));
    let (early, scalar) = if !head && spans.is_empty() && fields.headers.is_empty() {
        let values = entries.map(|field| types::View::new(&field.ty).value());
        (
            quote! {
                impl #raw {
                    const SCALAR_QUERY: ::core::primitive::bool = true
                        #(&& <#values as #ns_core::request::field::Value>::EARLY_QUERY)*;
                }
            },
            quote!(#raw::SCALAR_QUERY),
        )
    } else {
        (TokenStream::new(), quote!(false))
    };
    let pattern = quote!(#raw { #(#names: #locals,)* .. });
    let task = local("request");
    let count = spans.len();
    let (code, view, capture, layout) = if !spans.is_empty() {
        let types = scalars.iter().map(|field| &field.1);
        let data = quote!(#ns_core::request::frame::Fields<(#(#types,)*), #count>);
        let values = scalars.iter().map(|field| field.0);
        let tuple = quote!((#(#values,)*));
        let read = (!scalars.is_empty()).then(|| quote!(let #tuple = *#req.headers();));
        let code = quote! {
            impl ::core::convert::From<#raw> for #data {
                fn from(#pattern: #raw) -> Self {
                    Self::new(#tuple, [#(#spans),*])
                }
            }
        };
        (
            code,
            quote!(#read #(let #locals = #views;)*),
            Some(quote!({ let #req = &#task; #read (#(#owned,)*) })),
            Some(data),
        )
    } else {
        let code = quote! {
            impl ::core::convert::From<#raw> for #inner<'static> {
                fn from(#pattern: #raw) -> Self { (#(#views,)*) }
            }
        };
        let (input, capture) = if head {
            (
                quote!(super::#inner::from(*#req.headers())),
                Some(quote!(super::#inner::from(*#task.headers()))),
            )
        } else {
            (quote!(*#req), None)
        };
        (code, quote!(let (#(#locals,)*) = #input;), capture, None)
    };
    Ok(Binding {
        declaration: quote! {
            #vis type #inner<'d> = (#(#modes,)*);
            #[derive(::core::clone::Clone, ::core::marker::Copy, ::core::default::Default)]
            #vis struct #raw { #storage #state }
            #early
            #code
        },
        width: first + count,
        layout,
        view,
        headers,
        queries,
        scalar,
        capture,
    })
}
