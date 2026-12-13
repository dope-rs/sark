use syn::parse::ParseStream;

use crate::{
    handler::{
        configs::{self, Attrs},
        names,
    },
    response::headers,
    runtime::{H1, paths::Paths},
    types::Generics,
};

pub(crate) fn args(input: ParseStream<'_>) -> syn::Result<(syn::Expr, syn::Expr)> {
    let status = input.parse()?;
    input.parse::<syn::Token![,]>()?;
    let body = input.parse()?;
    if !input.is_empty() {
        input.parse::<syn::Token![,]>()?;
    }
    Ok((status, body))
}

pub(crate) fn build(
    paths: &Paths,
    (status, body): (syn::Expr, syn::Expr),
    mut st: syn::ItemStruct,
) -> syn::Result<proc_macro2::TokenStream> {
    if !matches!(st.fields, syn::Fields::Unit)
        || !st.generics.params.is_empty()
        || st.generics.where_clause.is_some()
    {
        return Err(syn::Error::new_spanned(
            st,
            "#[static_response] requires a unit struct without generics",
        ));
    }
    if names::is_function_name(&st.ident) {
        return Err(syn::Error::new_spanned(
            &st.ident,
            "static response declarations require a type-style name",
        ));
    }
    let attrs = Attrs::take(&mut st.attrs)?;
    let h1 = paths.h1();
    if attrs.required_gzip && matches!(h1, H1::Missing) {
        return Err(syn::Error::new_spanned(
            &st.ident,
            "#[gzip(required)] requires sark-h1",
        ));
    }
    let fixed = headers::statics(&st.attrs)?;
    st.attrs
        .retain(|attr| !attr.path().is_ident("header") && !attr.path().is_ident("header_static"));
    let name = &st.ident;
    let fields = headers::declaration(
        paths,
        name,
        &fixed,
        &Generics::new(st.generics.clone()),
        quote::quote!(),
        quote::quote!(#name),
    );
    let ns_core = &paths.core;
    let output =
        syn::parse2(quote::quote!(#ns_core::http::payload::response::declared::Reply<#name>))?;
    let metadata = configs::build(
        paths,
        name,
        &quote::ToTokens::to_token_stream(&st.generics),
        Some(&output),
        false,
        &attrs,
    );
    Ok(quote::quote! {
        #st

        #fields
        impl #ns_core::http::payload::response::declared::Spec for #name {
            const STATUS: #ns_core::http::payload::response::status::Code = #status;
            const BODY: &'static [::core::primitive::u8] = #body;
            const HEAD: #ns_core::http::payload::response::declared::Head<'static, #output> =
                #ns_core::http::payload::response::declared::Head::<#output>::new::<{
                    #ns_core::http::payload::response::declared::Head::<#output>::LEN
                }>();
        }

        #metadata
    })
}
