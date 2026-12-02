pub(crate) struct Attrs {
    pub(crate) required_gzip: bool,
    max_body: Option<syn::Expr>,
    date: bool,
    server: bool,
}

impl Attrs {
    pub(crate) fn take(source: &mut Vec<syn::Attribute>) -> syn::Result<Self> {
        let mut attrs = Self {
            required_gzip: false,
            max_body: None,
            date: true,
            server: true,
        };
        for attr in source.iter() {
            if attr.path().is_ident("gzip") {
                let option = attr.parse_args::<syn::Ident>()?;
                if option != "required" {
                    return Err(syn::Error::new_spanned(
                        option,
                        "unknown #[gzip(...)] option; expected `required`",
                    ));
                }
                if attrs.required_gzip {
                    return Err(syn::Error::new_spanned(attr, "duplicate #[gzip(required)]"));
                }
                attrs.required_gzip = true;
            } else if attr.path().is_ident("max_body") {
                if attrs.max_body.is_some() {
                    return Err(syn::Error::new_spanned(attr, "duplicate #[max_body(...)]"));
                }
                attrs.max_body = Some(attr.parse_args::<syn::Expr>()?);
            } else if attr.path().is_ident("skip") {
                attr.parse_nested_meta(|meta| {
                    if meta.path.is_ident("date") {
                        attrs.date = false;
                    } else if meta.path.is_ident("server") {
                        attrs.server = false;
                    } else {
                        return Err(
                            meta.error("unknown #[skip(...)] target; expected `date` | `server`")
                        );
                    }
                    Ok(())
                })?;
            }
        }
        source.retain(|attr| {
            let name = attr.path();
            !name.is_ident("gzip") && !name.is_ident("max_body") && !name.is_ident("skip")
        });
        Ok(attrs)
    }
}

pub(crate) fn build(
    paths: &crate::runtime::paths::Paths,
    name: &impl quote::ToTokens,
    parameters: &proc_macro2::TokenStream,
    output: Option<&syn::Type>,
    retained_body: bool,
    attrs: &Attrs,
    h1: crate::runtime::H1,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let ns_http = &paths.http;
    let max = match &attrs.max_body {
        Some(value) => quote!(#value),
        None => quote!(1024 * 1024),
    };
    let policy = match h1 {
        crate::runtime::H1::Available(_) => {
            let ns_h1 = &paths.h1;
            let mode = match output {
                Some(_) if attrs.required_gzip => quote!(#ns_h1::route::Mode::RequiredGzip),
                Some(_) if retained_body => quote!(#ns_h1::route::Mode::Gzip),
                Some(output) => {
                    let static_lifetime =
                        syn::Lifetime::new("'static", proc_macro2::Span::call_site());
                    let ty =
                        crate::types::Lifetimes::new(output).response(&static_lifetime, None, &[]);
                    quote! {
                        match <#ty as #ns_http::payload::response::dispatch::Response<
                            'static, 'static, #name,
                        >>::BODY {
                            #ns_http::payload::Kind::Inline => #ns_h1::route::Mode::Gzip,
                            #ns_http::payload::Kind::Static | #ns_http::payload::Kind::Stream =>
                                #ns_h1::route::Mode::Plain,
                        }
                    }
                }
                None => quote!(#ns_h1::route::Mode::Plain),
            };
            let date = if attrs.date {
                quote!(Include)
            } else {
                quote!(Omit)
            };
            let server = if attrs.server {
                quote!(Include)
            } else {
                quote!(Omit)
            };
            quote! {
                impl #parameters #ns_h1::route::PolicyOf for #name {
                    const POLICY: #ns_h1::route::Policy = #ns_h1::route::Policy::new(
                        #mode,
                        #ns_http::h1::head::response::Date::#date,
                        #ns_http::h1::head::response::Server::#server,
                    );
                }
            }
        }
        crate::runtime::H1::Missing => quote!(),
    };
    quote! {
        impl #parameters #name {
            pub const MAX_BODY: usize = #max;
        }
        #policy
    }
}
