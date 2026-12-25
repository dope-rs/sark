pub(super) fn sark() -> syn::Result<proc_macro2::TokenStream> {
    find("sark")
}

pub(super) fn fiber() -> syn::Result<proc_macro2::TokenStream> {
    find("sark-fiber")
}

pub(super) fn grpc() -> syn::Result<proc_macro2::TokenStream> {
    find("sark-grpc")
}

pub(super) fn find(package: &str) -> syn::Result<proc_macro2::TokenStream> {
    use proc_macro_crate::{FoundCrate, crate_name};
    use proc_macro2::Span;
    use syn::Error;
    let span = Span::call_site();
    match crate_name(package).map_err(|error| Error::new(span, error))? {
        FoundCrate::Itself => Ok(quote::quote!(crate)),
        FoundCrate::Name(name) => {
            use syn::Ident;
            let own = package.strip_prefix("sark-");
            // who gives it no name of his own knows it by that of its library
            let own = own.filter(|_own| name == package.replace('-', "_"));
            let name = Ident::new(own.unwrap_or(&name), span);
            Ok(quote::quote!(::#name))
        }
    }
}
