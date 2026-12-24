use crate::json::rules;

pub(super) struct Word {
    pub(super) id: syn::Ident,
    pub(super) ty: syn::Type,
    pub(super) tag: String,
    pub(super) code: proc_macro2::TokenStream,
}

impl Word {
    pub(super) fn parse(
        root: &proc_macro2::TokenStream,
        item: &syn::DeriveInput,
        rules: &mut rules::Rules,
    ) -> syn::Result<Option<Self>> {
        use crate::json::write::text::quoted;
        use quote::format_ident;
        use syn::{Data, Error, parse_quote};
        let (tag, name) = match (&item.data, rules.name.take()) {
            (Data::Struct(_), Some(name)) => match rules.tag.take() {
                Some(tag) => (tag, name),
                None => return Err(Error::new_spanned(name, "expected tag beside name")),
            },
            (_, Some(name)) => return Err(Error::new_spanned(name, "name an arm where it stands")),
            (Data::Struct(_), None) if rules.tag.is_some() => {
                return Err(Error::new_spanned(
                    &item.ident,
                    "expected name beside json tag",
                ));
            }
            _ => return Ok(None),
        };
        let (seen, key) = (&item.vis, format_ident!("__{}Word", item.ident));
        let text = quoted(&name.value());
        Ok(Some(Self {
            id: format_ident!("__word"),
            ty: parse_quote!(#root::json::derive::Is<#key>),
            tag,
            code: quote::quote! {
                #[doc(hidden)]
                #seen struct #key;
                impl #root::json::derive::Piece for #key {
                    const TEXT: &'static str = #text;
                }
            },
        }))
    }
}
