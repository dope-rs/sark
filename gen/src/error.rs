/// ```compile_fail
/// #[derive(sark::Error)]
/// enum Fault { #[from] Read(std::io::Error) }
/// ```
pub(super) fn derive(item: syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    use crate::item::stray;
    use syn::{Data, Error};
    const PLACE: &str = "the only field";
    stray(&item.attrs, "from", PLACE)?;
    let id = &item.ident;
    let Data::Enum(data) = &item.data else {
        return Err(Error::new_spanned(id, "expected an enum"));
    };
    let (head, args, tail) = item.generics.split_for_impl();
    let mut out = proc_macro2::TokenStream::new();
    for case in &data.variants {
        stray(&case.attrs, "from", PLACE)?;
        let name = &case.ident;
        for field in &case.fields {
            for attr in field
                .attrs
                .iter()
                .filter(|attr| attr.path().is_ident("from"))
            {
                use syn::Meta;
                if case.fields.len() != 1 || !matches!(attr.meta, Meta::Path(_)) {
                    return Err(Error::new_spanned(
                        attr,
                        "expected #[from] on the only field",
                    ));
                }
                let ty = &field.ty;
                let make = match &field.ident {
                    Some(key) => quote::quote!(Self::#name { #key: __error }),
                    None => quote::quote!(Self::#name(__error)),
                };
                out.extend(quote::quote! {
                    impl #head ::std::convert::From<#ty> for #id #args #tail {
                        fn from(__error: #ty) -> Self { #make }
                    }
                });
            }
        }
    }
    Ok(out)
}

pub(super) fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<proc_macro2::TokenStream> {
    use crate::paths;
    use syn::{LitInt, Token};
    let root = paths::sark()?;
    let code: LitInt = input.parse()?;
    let status = quote::quote!(#root::Status::fixed::<#code>());
    let text = if input.parse::<Option<Token![,]>>()?.is_some() && !input.is_empty() {
        use crate::text::open;
        use syn::Expr;
        if let Some(text) = open(input)? {
            return Ok(quote::quote!(#root::Error::text(#status, #text)));
        }
        let text: Expr = input.parse()?;
        input.parse::<Option<Token![,]>>()?;
        quote::quote!(Some(#text))
    } else {
        quote::quote!(None)
    };
    Ok(quote::quote!(const {
        const FIXED: &#root::Fixed = &#root::Fixed::new(#status, #text);
        #root::Error::fixed(FIXED)
    }))
}
