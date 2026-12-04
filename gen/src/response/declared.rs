use crate::{
    handler::{
        configs::{self, Attrs},
        names,
    },
    runtime::{H1, paths::Paths},
    types::Generics,
};

pub(crate) struct Args {
    status: syn::Expr,
    body: syn::Expr,
}

impl syn::parse::Parse for Args {
    fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<Self> {
        let status = input.parse()?;
        input.parse::<syn::Token![,]>()?;
        let body = input.parse()?;
        if !input.is_empty() {
            input.parse::<syn::Token![,]>()?;
        }
        Ok(Self { status, body })
    }
}

pub(crate) fn build(
    paths: &Paths,
    args: Args,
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
    let fixed = super::headers::statics(&st.attrs)?;
    st.attrs
        .retain(|attr| !attr.path().is_ident("header") && !attr.path().is_ident("header_static"));
    let name = &st.ident;
    let fields = super::headers::declaration(
        paths,
        name,
        &fixed,
        &Generics::new(st.generics.clone()),
        quote::quote!(),
        quote::quote!(#name),
    );
    let ns_http = &paths.http;
    let output = syn::parse2(quote::quote!(#ns_http::payload::response::declared::Reply<#name>))?;
    let metadata = configs::build(
        paths,
        name,
        &quote::ToTokens::to_token_stream(&st.generics),
        Some(&output),
        false,
        &attrs,
        h1,
    );
    let Args { status, body } = args;
    Ok(quote::quote! {
        #st

        #fields
        impl #ns_http::payload::response::declared::Spec for #name {
            const STATUS: #ns_http::payload::response::status::Code = #status;
            const BODY: &'static [::core::primitive::u8] = #body;
            const HEAD: #ns_http::payload::response::declared::Head<#output> =
                #ns_http::payload::response::declared::Head::<#output>::new::<{
                    #ns_http::payload::response::declared::Head::<#output>::LEN
                }>();
        }

        #metadata
    })
}
