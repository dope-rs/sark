pub(super) struct Resource {
    pub(super) id: syn::Ident,
    pub(super) ty: syn::Type,
    pub(super) from: Option<syn::Expr>,
    pub(super) join: syn::Expr,
}

pub(super) enum Field {
    State(proc_macro2::TokenStream),
    Resource(Box<Resource>),
}

impl Field {
    pub(super) fn read(field: &syn::Field) -> syn::Result<Self> {
        use syn::Error;
        let Some(id) = &field.ident else {
            return Err(Error::new_spanned(field, "expected a named field"));
        };
        const EXPECTED: &str = "expected #[state(value = ...)] or #[resource]";
        let mut value = None;
        let mut from = None;
        let mut join = None;
        let mut is_part = false;
        let mut seen = Vec::new();
        for attr in &field.attrs {
            if attr.path().is_ident("doc") {
                continue;
            }
            let is_state = attr.path().is_ident("state");
            if !is_state {
                use syn::Meta;
                if !attr.path().is_ident("resource") {
                    return Err(Error::new_spanned(attr.path(), EXPECTED));
                }
                is_part = true;
                if let Meta::Path(_) = attr.meta {
                    continue;
                }
            }
            attr.parse_nested_meta(|meta| {
                use crate::item::once;
                let slot = match (is_state, once(&meta, &mut seen)?.as_str()) {
                    (true, "value") => &mut value,
                    (false, "from") => &mut from,
                    (false, "join") => &mut join,
                    (true, _) => return Err(meta.error("expected value in #[state]")),
                    (false, _) => return Err(meta.error("expected from or join in #[resource]")),
                };
                *slot = Some(meta.value()?.parse::<syn::Expr>()?);
                Ok(())
            })?;
        }
        match (value, is_part) {
            (Some(value), false) => {
                use crate::server::owned;
                let value = owned(&value);
                Ok(Self::State(quote::quote!(#id: #value)))
            }
            (None, true) => {
                use syn::parse_quote;
                Ok(Self::Resource(Box::new(Resource {
                    id: id.clone(),
                    ty: field.ty.clone(),
                    from,
                    join: join.unwrap_or_else(|| parse_quote!(1)),
                })))
            }
            _ => Err(Error::new(id.span(), EXPECTED)),
        }
    }
}
