use crate::server::field;

pub(super) struct List {
    pub(super) types: proc_macro2::TokenStream,
    pub(super) asks: proc_macro2::TokenStream,
    pub(super) names: proc_macro2::TokenStream,
    configs: proc_macro2::TokenStream,
    borrows: proc_macro2::TokenStream,
    is_empty: bool,
}

impl List {
    pub(super) fn new(items: &[field::Resource], fiber: &proc_macro2::TokenStream) -> Self {
        let home = quote::quote!(#fiber::dope_fiber::resource);
        let empty = || quote::quote!(());
        let mut list = Self {
            types: empty(),
            asks: empty(),
            configs: empty(),
            borrows: empty(),
            names: empty(),
            is_empty: items.is_empty(),
        };
        for (at, item) in items.iter().enumerate().rev() {
            let field::Resource { id, ty, from, join } = item;
            let from = from
                .as_ref()
                .map_or_else(empty, |from| quote::quote!(&#from));
            let mut place = empty();
            for _ in 0..at {
                place = quote::quote!(#home::Next<#place>);
            }
            let Self {
                types,
                asks,
                configs,
                borrows,
                names,
                ..
            } = &list;
            let one = quote::quote!(<#ty as #home::Resource>);
            list = Self {
                types: quote::quote!((#ty, #types)),
                asks: quote::quote!((#one::Asks<'d, #place, { #join }>, #asks)),
                configs: quote::quote!((#one::Config<'_>, #configs)),
                borrows: quote::quote!((#from, #borrows)),
                names: quote::quote!((#id, #names)),
                is_empty: false,
            };
        }
        list
    }

    /// what the inputs have for each of them; clippy wants no unit where there is none
    pub(super) fn configs(&self) -> proc_macro2::TokenStream {
        if self.is_empty {
            return quote::quote!(
                fn configs(_: &Self::Inputs) {}
            );
        }
        let (types, values) = (&self.configs, &self.borrows);
        quote::quote!(fn configs(inputs: &Self::Inputs) -> #types { #values })
    }
}
