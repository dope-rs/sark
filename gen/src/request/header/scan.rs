use crate::{macros::tokens::local, runtime::paths::Paths};

pub(in crate::request) fn build(
    paths: &Paths,
    slot: &proc_macro2::TokenStream,
    span: &proc_macro2::TokenStream,
    set: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let ns_http = &paths.http;
    let [v_name, v_heads, v_slot, v_value, v_span] =
        ["name", "headers", "slot", "value", "span"].map(local);
    quote::quote! {
        fn slice(
            #v_name: &[::core::primitive::u8],
        ) -> ::core::option::Option<Self::Header> {
            #slot
        }

        fn span(
            #v_name: #ns_http::field::metadata::map::record::Span<'_>,
        ) -> ::core::option::Option<Self::Header> {
            if let ::core::option::Option::Some(#v_name) = #v_name.as_slice() {
                return Self::slice(#v_name);
            }
            #span
        }

        fn set(
            #v_heads: &mut Self::RawHeaders,
            #v_slot: Self::Header,
            #v_value: &[::core::primitive::u8],
            #v_span: #ns_http::request::span::Span,
        ) -> ::core::result::Result<(), Self::Error> {
            #set
        }
    }
}

pub(in crate::request) fn discard(paths: &Paths) -> proc_macro2::TokenStream {
    let ns_http = &paths.http;
    let v_slot = local("slot");
    quote::quote! {
        fn prefix(
            _: &[::core::primitive::u8],
        ) -> #ns_http::request::Prefix<Self::Header> {
            #ns_http::request::Prefix::Miss(0)
        }

        fn slice(
            _: &[::core::primitive::u8],
        ) -> ::core::option::Option<Self::Header> {
            ::core::option::Option::None
        }

        fn span(
            _: #ns_http::field::metadata::map::record::Span<'_>,
        ) -> ::core::option::Option<Self::Header> {
            ::core::option::Option::None
        }

        fn set(
            _: &mut Self::RawHeaders,
            #v_slot: Self::Header,
            _: &[::core::primitive::u8],
            _: #ns_http::request::span::Span,
        ) -> ::core::result::Result<(), Self::Error> {
            match #v_slot {}
        }
    }
}
