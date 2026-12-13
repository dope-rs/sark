use crate::{
    macros::tokens::local,
    request::values::{FieldPlan, emit_query},
    runtime::paths::Paths,
    types::ValueKind,
};

pub(super) fn unordered(
    paths: &Paths,
    plan: &FieldPlan<Option<ValueKind>>,
    identity: &proc_macro2::Ident,
) -> proc_macro2::TokenStream {
    let [entries, headers, input] = ["entries", "headers", "field"].map(local);
    let arms = plan.entries().iter().map(|field| {
        let index = field.slot;
        let slot = quote::format_ident!("Query{index}");
        let parsed = emit_query(paths, field.kind, quote::quote!(#identity::#slot));
        let ident = &field.ident;
        quote::quote! {
            if let ::core::option::Option::Some(#input) = #entries.matched::<Self, #index>() {
                if #headers.#ident.is_none() {
                    #headers.#ident = #parsed;
                } else {
                    let _ = #input.read();
                }
                continue;
            }
        }
    });
    quote::quote! {
        #(#arms)*
        let _ = ::core::iter::Iterator::next(#entries);
    }
}

pub(in crate::request) fn try_ordered(
    paths: &Paths,
    plan: &FieldPlan<Option<ValueKind>>,
    identity: &proc_macro2::Ident,
    symbols: &crate::types::Generics,
) -> syn::Result<proc_macro2::TokenStream> {
    let ns_core = &paths.core;
    let [v_heads, input, v_each, v_state, v_range] =
        ["headers", "field", "entries", "state", "range"].map(local);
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
            let index = field.slot;
            quote::quote! {
                #state => {
                    if let ::core::option::Option::Some(#input) = #v_each.matched::<Self, #index>() {
                        #v_heads.#ident = #assign;
                        #v_heads.#query = #next;
                        break;
                    }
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
