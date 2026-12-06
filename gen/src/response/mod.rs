use crate::runtime::paths::Paths;

pub(super) mod code;
pub(super) mod declared;
pub(crate) mod headers;
mod mode;

pub(super) use mode::Mode;

pub(super) fn name(paths: &Paths, value: &syn::LitStr) -> proc_macro2::TokenStream {
    let ns_http = &paths.http;
    let value = syn::LitByteStr::new(value.value().to_ascii_lowercase().as_bytes(), value.span());
    quote::quote_spanned! {value.span()=>
        #ns_http::literal!(#ns_http::field::storage::Lower::try_header(#value))
    }
}
