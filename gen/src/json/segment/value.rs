use crate::{
    json::{plan, scalar},
    runtime::paths::Paths,
};

fn try_field(value: proc_macro2::TokenStream) -> proc_macro2::TokenStream {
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
    context: proc_macro2::TokenStream,
) -> syn::Result<proc_macro2::TokenStream> {
    let ns_json = &paths.json;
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
            } else {
                quote::quote!(value.frame())
            }
        }
        scalar::Scalar::Token => {
            if field.mode.plain && !field.mode.raw {
                quote::quote!(value.inline_plain())
            } else {
                quote::quote!(value.inline_raw())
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
        quote::quote!((#decode).into_request(#context))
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
                break '__field ::core::result::Result::Err(#ns_json::parsing::Error::Missing(#name));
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
    values: [proc_macro2::TokenStream; 2],
    context: &proc_macro2::TokenStream,
) -> [proc_macro2::TokenStream; 2] {
    let ns_json = &paths.json;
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
        quote::quote!(#ns_json::segment::Nested::<_, #context>::retire)
    } else {
        quote::quote!(<#ty as #ns_json::segment::Decode<#context>>::release)
    };
    values.map(|value| {
        quote::quote! {
            if #release(#value, budget).is_pending() {
                return ::core::task::Poll::Pending;
            }
        }
    })
}
