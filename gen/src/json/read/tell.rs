use std::collections;

const FEW: usize = 2;

pub(in crate::json) struct Leaf {
    pub(in crate::json) text: String,
    pub(in crate::json) code: proc_macro2::TokenStream,
}

pub(in crate::json) fn is_plain(name: &str) -> bool {
    name.bytes()
        .all(|byte| matches!(byte, b' '..=b'~') && !b"\"\\".contains(&byte))
}

pub(super) fn keys(
    root: &proc_macro2::TokenStream,
    names: &[&str],
) -> [proc_macro2::TokenStream; 2] {
    [("is_first", '{'), ("is_next", ',')].map(|(way, sign)| {
        let way = quote::format_ident!("{way}");
        let names = names.iter().filter(|name| is_plain(name));
        let texts = names.map(|name| format!("{sign}\"{name}\":"));
        quote::quote!((false #(|| #root::json::derive::Steps(&mut *__from).#way(#texts))*))
    })
}

pub(super) fn tree(from: &proc_macro2::TokenStream, leaves: &[&Leaf]) -> proc_macro2::TokenStream {
    if leaves.len() <= FEW {
        let steps = leaves.iter().map(|leaf| {
            let (text, code) = (&leaf.text, &leaf.code);
            quote::quote!(if #from.is_word(#text) { #code })
        });
        return quote::quote!(#(#steps)*);
    }
    let least = leaves.iter().map(|leaf| leaf.text.len()).min();
    let place = (0..least.unwrap_or_default()).min_by_key(|place| cost(leaves, *place));
    let place = place.unwrap_or_default();
    let arms = split(leaves, place).into_iter().map(|(letter, leaves)| {
        let inner = tree(from, &leaves);
        quote::quote!(#letter => { #inner })
    });
    quote::quote! {
        match #from.letter(#place) {
            #(#arms)*
            _ => {}
        }
    }
}

fn split<'l>(leaves: &[&'l Leaf], place: usize) -> collections::BTreeMap<u8, Vec<&'l Leaf>> {
    let mut parts = collections::BTreeMap::new();
    for leaf in leaves {
        let part: &mut Vec<_> = parts.entry(leaf.text.as_bytes()[place]).or_default();
        part.push(*leaf);
    }
    parts
}

fn cost(leaves: &[&Leaf], place: usize) -> usize {
    let parts = split(leaves, place);
    parts.values().map(|part| part.len() * part.len()).sum()
}

pub(in crate::json) fn slots(count: usize) -> Vec<syn::Ident> {
    (0..count)
        .map(|at| quote::format_ident!("__v{}", at))
        .collect()
}
