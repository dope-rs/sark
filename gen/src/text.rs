/// the text that stands next, if it has braces to fill
pub(super) fn open(
    input: syn::parse::ParseStream<'_>,
) -> syn::Result<Option<proc_macro2::TokenStream>> {
    let next = input.fork().parse::<syn::LitStr>();
    let is_open = next.is_ok_and(|text| text.value().contains(['{', '}']));
    is_open.then(|| parse(input)).transpose()
}

pub(super) fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<proc_macro2::TokenStream> {
    use crate::paths;
    use syn::{Error, Token};
    let root = paths::sark()?;
    let fmt: syn::LitStr = input.parse()?;
    let text = fmt.value();
    let mut rest = text.as_str();
    let mut parts = Vec::new();
    let invalid = || Error::new(fmt.span(), "expected {} or {name}");
    while let Some(at) = rest.find(['{', '}']) {
        let (prefix, tail) = rest.split_at(at);
        if !prefix.is_empty() {
            parts.push(quote::quote!(#prefix));
        }
        let (name, tail) = tail
            .strip_prefix('{')
            .and_then(|s| s.split_once('}'))
            .ok_or_else(invalid)?;
        if name.is_empty() {
            input.parse::<Token![,]>()?;
            use syn::Expr;
            let arg: Expr = input.parse()?;
            parts.push(quote::quote!(#arg));
        } else {
            use syn::{Ident, parse_str};
            let id = parse_str::<Ident>(name).map_err(|_error| invalid())?;
            parts.push(quote::quote!(#id));
        }
        rest = tail;
    }
    input.parse::<Option<Token![,]>>()?;
    if !rest.is_empty() || parts.is_empty() {
        parts.push(quote::quote!(#rest));
    }
    while parts.len() > 8 {
        let tail = parts.split_off(parts.len() - 8);
        parts.push(quote::quote!((#(#tail,)*)));
    }
    Ok(quote::quote!(#root::Text((#(#parts,)*))))
}
