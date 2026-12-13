use proc_macro2::TokenStream;
use quote::quote;

use crate::runtime::paths::Paths;

pub(super) fn emit_scan(
    literals: &[(Vec<u8>, usize)],
    fallback: Option<usize>,
    paths: &Paths,
    names: &[syn::Ident; 3],
    only: &syn::Ident,
) -> Option<TokenStream> {
    let [tail, suffix, _] = names;
    let miss = fallback.map(|next| {
        let core = &paths.core;
        quote! {
            let #suffix = if #only {
                #core::http::field::scan::Match::find(b'/', #tail)
            } else {
                #core::http::field::scan::Match::find2(b'/', b'?', #tail)
            };
            #tail = match #suffix {
                ::core::option::Option::Some(#suffix) => #suffix.tail(),
                ::core::option::Option::None => &[],
            };
            ::core::option::Option::Some(#next)
        }
    });
    if literals.is_empty() {
        return miss;
    }
    let miss = miss.unwrap_or_else(|| quote!(::core::option::Option::None));
    let tree = branches(literals, 0, names, only);
    Some(quote! {
        '__sark_literal: {
            #tree
            #miss
        }
    })
}

fn branches(
    literals: &[(Vec<u8>, usize)],
    depth: usize,
    names: &[syn::Ident; 3],
    only: &syn::Ident,
) -> TokenStream {
    let Some(((first, next), rest)) = literals.split_first() else {
        return TokenStream::new();
    };
    let last = rest.last().map_or(first, |entry| &entry.0);
    let length = first[depth..]
        .iter()
        .zip(&last[depth..])
        .take_while(|(a, b)| a == b)
        .count();
    let end = depth + length;
    let [tail, suffix, prefix] = names;
    let (terminal, children) = if first.len() == end {
        let terminal = quote! {
            (::core::option::Option::None | ::core::option::Option::Some((b'/', _)), _) |
            (::core::option::Option::Some((b'?', _)), false) =>
                break '__sark_literal ::core::option::Option::Some(#next),
        };
        (terminal, rest)
    } else {
        (TokenStream::new(), literals)
    };
    let edges = children
        .chunk_by(|left, right| left.0[end] == right.0[end])
        .filter_map(|group| {
            let (literal, _) = group.first()?;
            let byte = literal[end];
            let child = branches(group, end + 1, names, only);
            Some(quote! {
                (::core::option::Option::Some((&#byte, #suffix)), _) => {
                    #tail = #suffix;
                    #child
                }
            })
        });
    let branch = quote! {
        match (#tail.split_first(), #only) {
            #terminal
            #( #edges, )*
            _ => {}
        }
    };
    if length == 0 {
        return branch;
    }
    let literal = proc_macro2::Literal::byte_string(&first[depth..end]);
    quote! {
        if let ::core::option::Option::Some((#prefix, #suffix)) =
            #tail.split_first_chunk::<#length>()
            && #prefix == #literal
        {
            #tail = #suffix;
            #branch
        }
    }
}
