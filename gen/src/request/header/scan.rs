use crate::{macros::tokens::local, runtime::paths::Paths};

pub(in crate::request) fn build(
    paths: &Paths,
    slot: &proc_macro2::TokenStream,
    span: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let ns_core = &paths.core;
    let v_name = local("name");
    quote::quote! {
        fn slice(
            #v_name: &[::core::primitive::u8],
        ) -> ::core::option::Option<Self::Header> {
            #slot
        }

        fn span(
            #v_name: #ns_core::http::field::metadata::map::record::Span<'_>,
        ) -> ::core::option::Option<Self::Header> {
            if let ::core::option::Option::Some(#v_name) = #v_name.as_slice() {
                return Self::slice(#v_name);
            }
            #span
        }
    }
}
