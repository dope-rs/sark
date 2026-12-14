use std::mem;

use proc_macro2::TokenStream;

use crate::{
    json::{plan, scalar},
    runtime::paths::Paths,
};

fn try_field(value: TokenStream) -> TokenStream {
    quote::quote! {
        match #value {
            ::core::result::Result::Ok(value) => value,
            ::core::result::Result::Err(error) => break '__field ::core::result::Result::Err(error.into()),
        }
    }
}

pub(super) fn scalar(
    paths: &Paths,
    field: &plan::JsonField,
    index: usize,
    request: bool,
) -> syn::Result<TokenStream> {
    let ns_core = &paths.core;
    let name = &field.name;
    let class = scalar::Classified::of(&field.ty)?;
    let decode = match class.scalar {
        scalar::Scalar::U64 => quote::quote!(value.u64()),
        scalar::Scalar::I64 => quote::quote!(value.i64()),
        scalar::Scalar::Bool => quote::quote!(value.boolean()),
        scalar::Scalar::Shared => {
            if field.mode.raw {
                quote::quote!(value.raw())
            } else if field.mode.plain {
                quote::quote!(value.plain())
            } else if field.mode.prepared && !request {
                quote::quote!(value.prepared())
            } else {
                quote::quote!(value.frame())
            }
        }
        scalar::Scalar::Token => {
            if field.mode.plain && !field.mode.raw {
                quote::quote!(#ns_core::json::Token::plain(value))
            } else {
                quote::quote!(#ns_core::json::Token::raw(value))
            }
        }
        scalar::Scalar::F64
        | scalar::Scalar::String
        | scalar::Scalar::Borrowed
        | scalar::Scalar::Bytes => {
            return Err(syn::Error::new_spanned(
                &field.ty,
                "unsupported segmented JSON field type",
            ));
        }
    };
    let decode = try_field(decode);
    let decode =
        if matches!(class.scalar, scalar::Scalar::Token) && !field.mode.raw && !field.mode.plain {
            quote::quote!((#decode).into())
        } else {
            decode
        };
    let decode = if request && matches!(class.scalar, scalar::Scalar::Shared) {
        quote::quote!((#decode).into_request(self.__context))
    } else {
        decode
    };
    let selected = try_field(quote::quote!(document.field(#index)));
    let value = if class.optional {
        quote::quote! {
            match #selected {
                ::core::option::Option::Some(value) if !value.is_null() => {
                    ::core::option::Option::Some(#decode)
                }
                ::core::option::Option::Some(_)
                | ::core::option::Option::None => ::core::option::Option::None,
            }
        }
    } else {
        quote::quote! {
            let ::core::option::Option::Some(value) = (#selected) else {
                break '__field ::core::result::Result::Err(#ns_core::json::parsing::Error::Missing(#name));
            };
            #decode
        }
    };
    Ok(quote::quote!('__field: { ::core::result::Result::Ok({ #value }) }))
}

pub(super) fn release(
    paths: &Paths,
    field: &plan::JsonField,
    ty: &syn::Type,
    values: [TokenStream; 2],
    context: &TokenStream,
) -> [TokenStream; 2] {
    let ns_core = &paths.core;
    if field.mode.seq && !field.mode.nested {
        return values.map(|value| {
            quote::quote! {
                {
                    let values = #value;
                    while !values.is_empty() {
                        if *budget == 0 {
                            return ::core::task::Poll::Pending;
                        }
                        *budget -= 1;
                        values.truncate(values.len() - 1);
                    }
                }
            }
        });
    }
    let release = if field.mode.seq {
        quote::quote!(#ns_core::json::segment::Nested::<_, #context>::retire)
    } else {
        quote::quote!(<#ty as #ns_core::json::segment::Decode<#context>>::release)
    };
    values.map(|value| {
        quote::quote! {
            if #release(#value, budget).is_pending() {
                return ::core::task::Poll::Pending;
            }
        }
    })
}

#[derive(Default)]
pub(super) struct Tree {
    pub(super) ty: TokenStream,
    pub(super) pattern: TokenStream,
    pub(super) step: TokenStream,
    pub(super) release: TokenStream,
}

pub(super) fn tree(paths: &Paths, leaves: &mut [Tree]) -> Tree {
    if let [leaf] = leaves {
        return mem::take(leaf);
    }
    let (left, right) = leaves.split_at_mut(leaves.len() / 2);
    let Tree {
        ty: a,
        pattern: p,
        step: first,
        release: l,
    } = tree(paths, left);
    let Tree {
        ty: b,
        pattern: q,
        step: last,
        release: r,
    } = tree(paths, right);
    let ns_core = &paths.core;
    let release = match (l.is_empty(), r.is_empty()) {
        (true, true) => TokenStream::new(),
        (false, true) => quote::quote! { let place = place.split().0; #l },
        (true, false) => quote::quote! { let place = place.split().1; #r },
        (false, false) => quote::quote! {
            let (left, right) = place.split();
            { let place = left; #l }
            { let place = right; #r }
        },
    };
    Tree {
        ty: quote::quote!((#a, #b)),
        pattern: quote::quote!((#p, #q)),
        step: quote::quote! {
            match place.select() {
                #ns_core::o3::base::Either::Left(place) => { #first }
                #ns_core::o3::base::Either::Right(place) => { #last }
            }
        },
        release,
    }
}
