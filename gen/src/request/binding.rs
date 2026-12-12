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
            let ns_http = &paths.http;
            let bytes = syn::LitByteStr::new(default.value().as_bytes(), default.span());
            return Ok([
                quote::quote!(&#bytes[..]),
                quote::quote! {
                    #ns_http::request::Bytes::new(
                        #req.owner().id(),
                        #ns_http::o3::buffer::storage::Shared::<#ns_http::o3::buffer::resident::State<'_>>::from(&#bytes[..])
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
        types::ValueKind::Query => unreachable!("query"),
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
    ty: &syn::Type,
    kind: types::ValueKind,
    default: Option<&syn::LitStr>,
    ident: &proc_macro2::Ident,
    req: &syn::Ident,
) -> syn::Result<[proc_macro2::TokenStream; 2]> {
    let ns_core = &paths.core;
    let [range, value] = ["range", "value"].map(local);
    let default = if types::View::new(ty).is_optional() {
        None
    } else {
        let default = default.ok_or_else(|| {
            let message = match kind {
                types::ValueKind::Bytes => {
                    "non-Option request header/query Shared fields require default = \"...\""
                }
                _ => "non-Option request header/query typed fields require default = \"...\"",
            };
            syn::Error::new_spanned(ty, message)
        })?;
        Some(defaults(paths, kind, default, req)?)
    };
    Ok([true, false].map(|borrowed| {
        let read = if borrowed {
            quote::quote!(get())
        } else {
            quote::quote!(try_get()?)
        };
        let read = quote::quote! {
            unsafe { #ns_core::request::frame::raw::Bound::new(#req, #range) }.#read
        };
        let fallback = default
            .as_ref()
            .map(|[view, own]| if borrowed { view } else { own });
        match (kind, fallback) {
            (types::ValueKind::Bytes, None) => quote::quote! {
                match #ident {
                    ::core::option::Option::Some(#range) => ::core::option::Option::Some(#read),
                    ::core::option::Option::None => ::core::option::Option::None,
                }
            },
            (types::ValueKind::Bytes, Some(fallback)) => {
                quote::quote! {
                    match #ident {
                        ::core::option::Option::Some(#range) => #read,
                        ::core::option::Option::None => #fallback,
                    }
                }
            }
            (_, None) => quote::quote! { #ident },
            (_, Some(fallback)) => {
                quote::quote! {
                    match #ident {
                        ::core::option::Option::Some(#value) => #value,
                        ::core::option::Option::None => #fallback,
                    }
                }
            }
        }
    }))
}

pub(super) struct Binding {
    pub(super) declaration: TokenStream,
    pub(super) code: TokenStream,
    pub(super) view: TokenStream,
    pub(super) kinds: Vec<types::ValueKind>,
    pub(super) projection: TokenStream,
    pub(super) scalar: TokenStream,
    pub(super) wire: bool,
    pub(super) capture: TokenStream,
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
        schema,
        symbols,
    } = *decl;
    let ordered = ordered && !fields.queries.is_empty();
    let entries = fields.headers.iter().chain(&fields.queries);
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let req = symbols.ident("req");
    let query = symbols.ident("__query");
    use syn::Type;
    let names: Vec<&syn::Ident> = entries.clone().map(|field| &field.ident).collect();
    let head = fields.peer.is_some() || !fields.paths.is_empty();
    if names.is_empty() {
        return Ok(Binding {
            declaration: TokenStream::new(),
            code: TokenStream::new(),
            view: TokenStream::new(),
            kinds: Vec::new(),
            projection: if head {
                quote!(Wire)
            } else {
                quote!(Values<()>)
            },
            scalar: (!head).into_token_stream(),
            capture: quote!(()),
            wire: head,
        });
    }
    let locals: Vec<_> = (0..names.len())
        .map(|index| symbols.ident(&format!("__sark_field{index}")))
        .collect();
    let tys: Vec<&Type> = entries.clone().map(|field| &field.ty).collect();
    let modes: Vec<Type> = tys.iter().map(|ty| types::retained(ty, paths)).collect();
    let mut kinds = Vec::with_capacity(tys.len());
    let raw_ty: Vec<Type> = entries
        .clone()
        .enumerate()
        .map(|(index, field)| {
            let view = types::View::new(&field.ty);
            let kind = match view.kind() {
                Err(_) if index >= fields.headers.len()
                    && view.is_optional()
                    && field.default.is_none() =>
                {
                    types::ValueKind::Query
                }
                kind => kind?,
            };
            kinds.push(kind);
            Ok(view.raw(paths, kind))
        })
        .collect::<syn::Result<_>>()?;
    let state = if ordered {
        quote::quote! { #query: ::core::primitive::u8, }
    } else {
        quote::quote! {}
    };
    let mut views = Vec::new();
    let mut owned = Vec::new();
    for ((spec, kind), local) in entries.zip(&kinds).zip(&locals) {
        let [view, own] = field(paths, &spec.ty, *kind, spec.default.as_ref(), local, &req)?;
        views.push(view);
        owned.push(own);
    }
    members.extend(
        names
            .iter()
            .zip(&locals)
            .map(|(name, value)| quote::quote!(#name: #value)),
    );
    let bytes = kinds
        .iter()
        .any(|kind| matches!(kind, types::ValueKind::Bytes));
    let wire = head || bytes;
    let (early, scalar) = if !wire && fields.headers.is_empty() {
        let values = tys.iter().map(|ty| types::View::new(ty).value());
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
    let (code, view, capture) = if bytes {
        let frame = quote!(<#schema<'static> as #ns_core::route::Schema>::Frame);
        let read = quote!(let #pattern = *#req.headers(););
        let code = quote! {
            impl #raw {
                fn try_from_task<'d>(#req: &#ns_core::request::raw::Parsed<
                    #ns_core::request::Parts<'d, #frame>, #schema<'static>,
                >) -> ::core::result::Result<#inner<'d>, #ns_http::o3::mem::rc::Error> {
                    #read
                    ::core::result::Result::Ok((#(#owned,)*))
                }
            }
        };
        (
            code,
            quote!(#read #(let #locals = #views;)*),
            quote!(#raw::try_from_task(&#task).map_err(#ns_core::route::Input::Retain)?),
        )
    } else {
        let code = quote! {
            impl ::core::convert::From<#raw> for #inner<'static> {
                fn from(#pattern: #raw) -> Self { (#(#views,)*) }
            }
        };
        let input = if head {
            quote!(#inner::from(*#req.headers()))
        } else {
            quote!(*#req)
        };
        (
            code,
            quote!(let (#(#locals,)*) = #input;),
            quote!(#inner::from(*#task.headers())),
        )
    };
    Ok(Binding {
        declaration: quote! {
            #vis type #inner<'d> = (#(#modes,)*);
            #[derive(::core::clone::Clone, ::core::marker::Copy, ::core::default::Default)]
            #vis struct #raw { #( #names: #raw_ty, )* #state }
            #early
        },
        code,
        view,
        kinds,
        projection: if wire {
            quote!(Wire)
        } else {
            quote!(Values<#inner<'static>>)
        },
        scalar,
        capture,
        wire,
    })
}
