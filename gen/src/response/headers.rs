//! Static and dynamic response headers.

use std::ops;

use syn::{parse, spanned::Spanned};

use crate::runtime::paths::Paths;

pub(super) fn name(attrs: &[syn::Attribute]) -> syn::Result<Option<syn::LitStr>> {
    let mut found = None;
    for attr in attrs {
        if !attr.path().is_ident("header") {
            continue;
        }
        if found.is_some() {
            return Err(syn::Error::new_spanned(
                attr,
                "duplicate #[header(...)] attribute",
            ));
        }
        found = Some(attr.parse_args::<syn::LitStr>()?);
    }
    Ok(found)
}

pub(super) fn statics(attrs: &[syn::Attribute]) -> syn::Result<Vec<(syn::LitStr, syn::LitStr)>> {
    let mut out = Vec::new();
    for attr in attrs {
        if !attr.path().is_ident("header_static") && !attr.path().is_ident("header") {
            continue;
        }
        let (name, value) = attr.parse_args_with(|input: parse::ParseStream<'_>| {
            let name = input.parse::<syn::LitStr>()?;
            input.parse::<syn::Token![,]>()?;
            let value = input.parse()?;
            Ok((name, value))
        })?;
        out.push((name, value));
    }
    Ok(out)
}

pub(super) fn build(
    paths: &Paths,
    name: &syn::Ident,
    vars: &[(syn::Ident, syn::LitStr)],
    fixed: &[(syn::LitStr, syn::LitStr)],
    value: &syn::Ident,
    names: &crate::types::Generics,
) -> proc_macro2::TokenStream {
    if vars.is_empty() && fixed.is_empty() {
        return quote::quote!(::core::marker::PhantomData::<()>);
    }
    let ns_core = &paths.core;
    let sink = names.ident("sink");
    let out = names.ident("__SarkSink");
    let source = names.ident("__SarkFields");
    let mut values = Vec::with_capacity(vars.len());
    let mut emits = Vec::with_capacity(vars.len());
    for (index, (ident, header)) in vars.iter().enumerate() {
        let (_, name) = super::name(paths, header);
        let index = syn::Index::from(index);
        values.push(quote::quote!(#value.#ident));
        emits.push(quote::quote! {
            let #sink = #sink.field(
                #name,
                #ns_core::http::field::AsValue::as_value(&self.#index),
            )?;
        });
    }

    let lifetime = names.lifetime("field");
    let params = (0..vars.len())
        .map(|index| names.ident(&format!("__Header{index}")))
        .collect::<Vec<_>>();
    let args = (!params.is_empty()).then(|| quote::quote!(<#(#params),*>));
    let bounds =
        (!params.is_empty()).then(|| quote::quote!(<#(#params: #ns_core::http::field::AsValue),*>));
    let (group, writes) = if fixed.is_empty() {
        (quote::quote!(), quote::quote!())
    } else {
        (
            declaration(
                paths,
                name,
                fixed,
                names,
                quote::quote!(#args),
                quote::quote!(#source #args),
            ),
            quote::quote! {
                let #sink = #ns_core::http::field::Sink::<#ns_core::http::payload::response::headers::Application>
                    ::declared::<Self>(#sink)?;
            },
        )
    };
    if vars.is_empty() {
        return quote::quote! {{
            struct #source;
            #group
            ::core::marker::PhantomData::<#source>
        }};
    }
    quote::quote! {{
        struct #source #args (#(#params,)*);
        #group

        impl #bounds #ns_core::http::field::Source<#ns_core::http::payload::response::headers::Application>
            for #source #args
        {
            fn emit<#lifetime, #out: #ns_core::http::field::Sink<#lifetime, #ns_core::http::payload::response::headers::Application>>(
                &#lifetime self,
                #sink: #out,
            ) -> ::core::result::Result<#out, #out::Error> {
                #writes
                #(#emits)*
                ::core::result::Result::Ok(#sink)
            }
        }
        #source(#(#values,)*)
    }}
}

pub(super) fn declaration(
    paths: &Paths,
    name: &impl Spanned,
    fixed: &[(syn::LitStr, syn::LitStr)],
    names: &crate::types::Generics,
    params: proc_macro2::TokenStream,
    source: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let ns_core = &paths.core;
    let mut fields = Vec::with_capacity(fixed.len());
    let mut huffman = Vec::with_capacity(fixed.len());
    let codec = quote::quote!(#ns_core::http::field::metadata::hpack::huffman::source);
    let mut wire = Vec::new();
    for (name, value) in fixed {
        let (lower, key) = super::name(paths, name);
        let text = value.value();
        wire.extend_from_slice(lower.as_bytes());
        wire.extend_from_slice(b": ");
        wire.extend_from_slice(text.as_bytes());
        wire.extend_from_slice(b"\r\n");
        let value = syn::LitByteStr::new(text.as_bytes(), value.span());
        let content = quote::quote_spanned! {value.span()=>
            #ns_core::literal!(#ns_core::http::field::Value::try_bytes(#value))
        };
        fields.push(quote::quote! {
            #ns_core::http::field::Entry::new(#key, #content)
        });
        huffman.push(quote::quote! {
            (&const { #ns_core::literal!(
                #codec::Literal::<{ #codec::Source::new(#value).shorter_len() }>
                    ::try_new(#value)
            ) }).shorter()
        });
    }
    let wire = syn::LitByteStr::new(&wire, name.span());
    let entries = names.ident("__SARK_FIELDS");
    let lines = lines(ns_core, 0..fields.len());
    quote::quote! {
        impl #params #ns_core::http::payload::response::headers::Fields for #source {
            const FIELDS: #ns_core::http::payload::response::headers::Group<'static> = {
                const #entries: &[#ns_core::http::field::Entry<'static, #ns_core::http::payload::response::headers::Application>] = &[#(#fields),*];
                #ns_core::literal!(#ns_core::http::payload::response::headers::Group::try_new(#entries, #wire))
            };
            const HUFFMAN: &'static [#codec::Shorter<'static>] = &[#(#huffman),*];
            type Lines = #lines;
        }
    }
}

fn lines(core: &proc_macro2::TokenStream, range: ops::Range<usize>) -> proc_macro2::TokenStream {
    if range.is_empty() {
        return quote::quote!(());
    }
    let mid = range.start + range.len() / 2;
    let left = lines(core, range.start..mid);
    let right = lines(core, mid + 1..range.end);
    quote::quote!(#core::http::payload::response::headers::Line<Self, #mid, #left, #right>)
}

pub(super) fn status(attrs: &[syn::Attribute]) -> syn::Result<Option<syn::Expr>> {
    let mut status = None;
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("status")) {
        if status.is_some() {
            return Err(syn::Error::new_spanned(attr, "duplicate #[status(...)]"));
        }
        status = Some(attr.parse_args::<syn::Expr>()?);
    }
    Ok(status)
}

pub(crate) fn success(
    paths: &Paths,
    name: &proc_macro2::TokenStream,
    attrs: &mut Vec<syn::Attribute>,
    names: &crate::types::Generics,
) -> syn::Result<Option<proc_macro2::TokenStream>> {
    let status = status(attrs)?;
    let fixed = statics(attrs)?;
    let Some(status) = status else {
        if let Some((name, _)) = fixed.first() {
            return Err(syn::Error::new_spanned(
                name,
                "handler headers require #[status(...)]",
            ));
        }
        return Ok(None);
    };
    attrs.retain(|attr| {
        let path = attr.path();
        !path.is_ident("status") && !path.is_ident("header") && !path.is_ident("header_static")
    });
    let fields = declaration(
        paths,
        name,
        &fixed,
        names,
        quote::quote!(),
        quote::quote!(#name),
    );
    let core = &paths.core;
    Ok(Some(quote::quote! {
        #fields
        impl #core::http::payload::response::dispatch::Success for #name {
            const STATUS: #core::http::payload::response::status::Code = #status;
        }
    }))
}
