use crate::{
    macros::tokens::local,
    request::values::{FieldPlan, emit_query},
    runtime::paths::Paths,
};

fn pattern(
    name: &[u8],
    bytes: &proc_macro2::Ident,
    syntax: &proc_macro2::Ident,
) -> Option<proc_macro2::TokenStream> {
    if name.iter().any(|byte| matches!(byte, b'=' | b'&')) {
        return None;
    }
    let len = name.len();
    let line = !name.contains(&b' ');
    Some(quote::quote! {
        [#(#name,)*] | [#(#name,)* b'=' | b'&' | b' ', ..]
        if if #syntax::LINE { #line && #bytes.len() != #len }
        else { #bytes.get(#len) != ::core::option::Option::Some(&b' ') }
    })
}

fn matched(
    paths: &Paths,
    name: &[u8],
    entries: &proc_macro2::Ident,
    bytes: &proc_macro2::Ident,
) -> proc_macro2::TokenStream {
    let http = &paths.http;
    let field = local("field");
    let literal = syn::LitByteStr::new(name, proc_macro2::Span::call_site());
    let len = name.len();
    quote::quote! {
        let #field = unsafe {
            #http::request::query::raw::Field::matched::<{
                #http::request::query::Uri::<false>::is_uri_name(#literal)
            }>(#entries, #len, #len + ::core::primitive::usize::from(
                #bytes.get(#len) == ::core::option::Option::Some(&b'=')
            ))
        };
    }
}

pub(super) fn unordered(
    paths: &Paths,
    plan: &FieldPlan,
    identity: &proc_macro2::Ident,
    syntax: &proc_macro2::Ident,
) -> proc_macro2::TokenStream {
    let [bytes, entries, headers] = ["bytes", "entries", "headers"].map(local);
    let arms = plan.entries().iter().filter_map(|field| {
        let pattern = pattern(&field.bytes, &bytes, syntax)?;
        let matched = matched(paths, &field.bytes, &entries, &bytes);
        let input = local("field");
        let slot = quote::format_ident!("Query{}", field.slot);
        let parsed = emit_query(paths, field.kind, quote::quote!(#identity::#slot));
        let ident = &field.ident;
        Some(quote::quote! { #pattern => {
            #matched
            if #headers.#ident.is_none() {
                #headers.#ident = #parsed;
            } else {
                let _ = #input.read();
            }
        } })
    });
    quote::quote! {
        match #bytes {
            #(#arms,)*
            _ => { let _ = ::core::iter::Iterator::next(#entries); }
        }
    }
}

pub(in crate::request) fn try_ordered(
    paths: &Paths,
    plan: &FieldPlan,
    identity: &proc_macro2::Ident,
    symbols: &crate::types::Generics,
    syntax: &proc_macro2::Ident,
) -> syn::Result<proc_macro2::TokenStream> {
    let ns_core = &paths.core;
    let [v_heads, v_bytes, v_each, v_state, v_range] =
        ["headers", "bytes", "entries", "state", "range"].map(local);
    let query = symbols.ident("__query");
    let fields = plan.entries();
    if let Some(field) = fields.get(usize::from(u8::MAX)) {
        return Err(syn::Error::new(
            field.span,
            "request supports at most 255 query fields",
        ));
    }
    let states: Vec<_> = fields
        .iter()
        .zip((0u8..u8::MAX).zip(1u8..=u8::MAX))
        .map(|(field, (state, next))| {
            let ident = &field.ident;
            let slot = quote::format_ident!("Query{state}");
            let assign = emit_query(paths, field.kind, quote::quote!(#identity::#slot));
            let selected = pattern(&field.bytes, &v_bytes, syntax).map(|pattern| {
                let matched = matched(paths, &field.bytes, &v_each, &v_bytes);
                quote::quote! {
                    if ::core::matches!(#v_bytes, #pattern) {
                        #matched
                        #v_heads.#ident = #assign;
                        #v_heads.#query = #next;
                        break;
                    }
                }
            });
            quote::quote! {
                #state => {
                    #selected
                    #v_heads.#query = #next;
                }
            }
        })
        .collect();
    let count = fields.len();
    Ok(quote::quote! {
        loop {
            match #v_heads.#query {
                #( #states, )*
                #v_state => {
                    let #v_range = #v_each.take_name().range();
                    return ::core::result::Result::Err(#ns_core::route::Error::QueryExhausted {
                        state: #v_state,
                        fields: #count,
                        start: #v_range.start,
                        end: #v_range.end,
                    });
                }
            }
        }
    })
}
