use crate::{runtime::paths::Paths, types::Lifetimes};

pub(crate) struct Attrs {
    pub(crate) required_gzip: bool,
    max_body: Option<syn::Expr>,
    date: bool,
    gzip: bool,
}

impl Attrs {
    pub(crate) const DEFAULT: Self = Self {
        required_gzip: false,
        max_body: None,
        date: true,
        gzip: true,
    };

    pub(crate) fn take(source: &mut Vec<syn::Attribute>) -> syn::Result<Self> {
        let mut attrs = Self::DEFAULT;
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
                    } else if meta.path.is_ident("gzip") {
                        attrs.gzip = false;
                    } else {
                        return Err(
                            meta.error("unknown #[skip(...)] target; expected `date` | `gzip`")
                        );
                    }
                    Ok(())
                })?;
            }
        }
        if attrs.required_gzip && !attrs.gzip {
            return Err(syn::Error::new(
                proc_macro2::Span::call_site(),
                "#[gzip(required)] conflicts with #[skip(gzip)]",
            ));
        }
        source.retain(|attr| {
            let name = attr.path();
            !name.is_ident("gzip") && !name.is_ident("max_body") && !name.is_ident("skip")
        });
        Ok(attrs)
    }
}

pub(crate) fn build(
    paths: &Paths,
    name: &impl quote::ToTokens,
    params: &proc_macro2::TokenStream,
    output: Option<&syn::Type>,
    retained: bool,
    attrs: &Attrs,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let ns_core = &paths.core;
    let max = match &attrs.max_body {
        Some(value) => quote!(#value),
        None => quote!(1024 * 1024),
    };
    let route = quote!(#ns_core::http::payload::response::dispatch::route);
    let mode = match output {
        Some(_) if !attrs.gzip => quote!(#route::Mode::Plain),
        Some(_) if attrs.required_gzip => quote!(#route::Mode::RequiredGzip),
        Some(_) if retained => quote!(#route::Mode::Gzip),
        Some(output) => {
            let lifetime = syn::Lifetime::new("'static", proc_macro2::Span::call_site());
            let ty = Lifetimes::new(output).response(&lifetime, None, &[]);
            let emit = quote! {
                <#ty as #ns_core::http::payload::response::dispatch::Emit<'static, 'static, #name>>
            };
            quote! {
                match #emit::BODY {
                    #ns_core::http::payload::Kind::Inline
                        if #emit::MAX_LEN < <#ns_core::http::payload::compress::Gzip
                            as #ns_core::http::payload::compress::Compression>::OPTIONAL_MIN =>
                        #route::Mode::Plain,
                    #ns_core::http::payload::Kind::Inline => #route::Mode::Gzip,
                    #ns_core::http::payload::Kind::Static | #ns_core::http::payload::Kind::Stream =>
                        #route::Mode::Plain,
                }
            }
        }
        None => quote!(#route::Mode::Plain),
    };
    let stamp = if attrs.date {
        quote!(#ns_core::http::field::date::Stamp)
    } else {
        quote!(#ns_core::http::field::date::Omit)
    };
    quote! {
        impl #params #name {
            pub const MAX_BODY: usize = #max;
        }
        impl #params #route::PolicyOf for #name {
            type Stamp = #stamp;
            const POLICY: #route::Policy = #route::Policy::new(#mode);
        }
    }
}
