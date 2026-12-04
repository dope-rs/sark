use crate::{
    macros::tokens::local,
    request::values::{FieldPlan, emit_query},
    runtime::paths::Paths,
};

fn pattern(name: &[u8]) -> Option<proc_macro2::TokenStream> {
    if name.iter().any(|byte| matches!(byte, b'=' | b'&')) {
        return None;
    }
    Some(quote::quote! { [#(#name,)*] | [#(#name,)* b'=', ..] })
}

pub(super) fn unordered(
    paths: &Paths,
    plan: &FieldPlan,
    identity: &proc_macro2::Ident,
) -> proc_macro2::TokenStream {
    let [entry, headers] = ["entry", "headers"].map(local);
    let arms = plan.entries().iter().filter_map(|field| {
        let pattern = pattern(&field.bytes)?;
        let start = field.bytes.len() + 1;
        let slot = quote::format_ident!("Query{}", field.slot);
        let parsed = emit_query(paths, field.kind, quote::quote!(#identity::#slot));
        let ident = &field.ident;
        Some(quote::quote! { #pattern => {
            if #headers.#ident.is_none() {
                let #entry = #entry.skip(#start);
                #headers.#ident = #parsed;
            }
        } })
    });
    quote::quote! {
        match #entry.as_bytes() {
            #(#arms,)*
            _ => {}
        }
    }
}

pub(in crate::request) fn try_ordered(
    paths: &Paths,
    plan: &FieldPlan,
    identity: &proc_macro2::Ident,
    symbols: &crate::types::Generics,
) -> syn::Result<proc_macro2::TokenStream> {
    let ns_core = &paths.core;
    let [v_heads, v_entry, v_state, v_range] = ["headers", "entry", "state", "range"].map(local);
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
            let matched = pattern(&field.bytes).map(|pattern| {
                let start = field.bytes.len() + 1;
                quote::quote! {
                    if ::core::matches!(#v_entry.as_bytes(), #pattern) {
                        let #v_entry = #v_entry.skip(#start);
                        #v_heads.#ident = #assign;
                        #v_heads.#query = #next;
                        break;
                    }
                }
            });
            quote::quote! {
                #state => {
                    #matched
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
                    let #v_range = #v_entry.split().0.range();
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
