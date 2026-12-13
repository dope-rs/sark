use crate::runtime::paths::Paths;

pub(super) mod code;
pub(super) mod declared;
pub(crate) mod headers;
mod mode;

pub(super) use mode::Mode;

pub(super) fn name(paths: &Paths, value: &syn::LitStr) -> (String, proc_macro2::TokenStream) {
    let ns_core = &paths.core;
    let mut lower = value.value();
    lower.make_ascii_lowercase();
    let name = syn::LitByteStr::new(lower.as_bytes(), value.span());
    let key = quote::quote_spanned! {value.span()=>
        #ns_core::literal!(#ns_core::http::field::Lower::try_header(#name))
    };
    (lower, key)
}
