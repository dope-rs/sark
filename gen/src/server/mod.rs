mod field;
mod list;

pub(super) fn owned(expr: &syn::Expr) -> proc_macro2::TokenStream {
    match expr {
        syn::Expr::Field(_) => quote::quote!((#expr).clone()),
        syn::Expr::Array(array) => {
            let items = array.elems.iter().map(owned);
            quote::quote!([#(#items),*])
        }
        _ => quote::quote!(#expr),
    }
}

fn logger(
    name: &syn::Ident,
    log: Option<syn::Path>,
    fiber: &proc_macro2::TokenStream,
) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
    use quote::format_ident;
    let home = format_ident!("__{name}");
    let root = match log
        .as_ref()
        .map(|log| (log.leading_colon, log.segments.first()))
    {
        Some((None, Some(first))) if first.ident != "crate" => Some(quote::quote!(super::)),
        _ => None,
    };
    let log = match log {
        Some(log) => quote::quote!(#log),
        None => quote::quote!(#fiber::log::Stderr),
    };
    let names = quote::quote! {
        mod #home {
            pub(crate) use #root #log as Logger;
        }
        pub(crate) use #home::*;
    };
    (names, log)
}

/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h1 = *inputs, cert = "cert.pem", key = "key.pem")]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[get("/")]
///     fn home() -> &'static str { "home" }
/// }
/// ```
/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
/// #[state(value = 0)]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[get("/")]
///     fn home() -> &'static str { "home" }
/// }
/// ```
/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
/// #[http(coding = sark::Coding::Gzip)]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[get("/")]
///     fn home() -> &'static str { "home" }
/// }
/// ```
pub(super) fn derive(item: syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    use crate::{paths, server::list::List};
    use syn::{Data, Error};
    let sark = paths::sark()?;
    let name = &item.ident;
    let Data::Struct(data) = &item.data else {
        return Err(Error::new(name.span(), "expected a server struct"));
    };
    let fiber = paths::fiber()?;
    let mut states = Vec::new();
    let mut parts = Vec::new();
    for item in &data.fields {
        use crate::server::field::Field;
        match Field::read(item)? {
            Field::State(value) => states.push(value),
            Field::Resource(item) => parts.push(*item),
        }
    }
    let ids: Vec<_> = parts.iter().map(|part| &part.id).collect();
    // Read resources used only to build state so rustc sees the fields as used.
    let kept = ids.iter().filter(|id| {
        use crate::is_in;
        let name = id.to_string();
        states.iter().any(|state| is_in(state.clone(), &name))
    });
    let List {
        types,
        asks,
        configs,
        borrows,
        names,
    } = List::new(&parts, &fiber);
    let configs = if parts.is_empty() {
        quote::quote!(
            fn configs(_: &Self::Inputs) {}
        )
    } else {
        quote::quote!(fn configs(inputs: &Self::Inputs) -> #configs { #borrows })
    };
    let run = quote::quote!(#fiber::run);
    let mut policy = quote::quote!(#run::Public);
    let mut inputs = None;
    let mut doors = Vec::new();
    let mut listen = None;
    let mut seen = Vec::new();
    let mut options = proc_macro2::TokenStream::new();
    let mut log = None;
    let mut cert = None;
    let mut secret = None;
    let mut logs = false;
    for key in ["state", "resource"] {
        use crate::item::stray;
        stray(&item.attrs, key, "a field")?;
    }
    for attr in &item.attrs {
        let http = attr.path().is_ident("http");
        if !http && !attr.path().is_ident("server") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            use crate::item::once;
            use syn::Type;
            let word = once(&meta, &mut seen)?;
            let tag = word.as_str();
            let is_http = matches!(
                tag,
                "access" | "rate" | "cors" | "uncached" | "body" | "coding"
            );
            if is_http != http {
                return Err(meta.error(if http {
                    "expected access, rate, cors, uncached, body or coding in #[http]"
                } else {
                    "expected this option in #[http] instead of #[server]"
                }));
            }
            let value = meta.value()?;
            match tag {
                "inputs" => inputs = Some(value.parse::<Type>()?),
                "log" => log = Some(value.parse::<syn::Path>()?),
                "policy" => {
                    let ty: Type = value.parse()?;
                    policy = quote::quote!(#ty);
                }
                "h1" | "h2c" | "h2" | "h3" | "https" | "unix" | "listen" => {
                    if listen.is_some() || tag == "listen" && !doors.is_empty() {
                        return Err(meta.error("cannot combine listen with individual listeners (h1, h2c, h2, h3, https or unix)"));
                    }
                    let expr = value.parse::<syn::Expr>()?;
                    match tag {
                        "listen" => listen = Some(owned(&expr)),
                        "unix" => {
                            let path = owned(&expr);
                            doors.push(quote::quote!(#sark::Listener::Unix((#path).into())));
                        }
                        _ => {
                            let kind = match tag {
                                "h1" => quote::quote!(Http),
                                "h2c" => quote::quote!(H2c),
                                "h2" => quote::quote!(H2),
                                "h3" => quote::quote!(H3),
                                _ => quote::quote!(Https),
                            };
                            doors.push(quote::quote!(#sark::Listener::#kind(#expr)));
                        }
                    }
                }
                "cert" | "key" => {
                    let file = owned(&value.parse::<syn::Expr>()?);
                    let slot = if tag == "cert" {
                        &mut cert
                    } else {
                        &mut secret
                    };
                    *slot = Some(quote::quote!((#file).into()));
                }
                "workers" => {
                    use syn::Lit;
                    let expr = value.parse::<syn::Expr>()?;
                    let count = if let syn::Expr::Lit(syn::ExprLit {
                        lit: Lit::Int(n), ..
                    }) = &expr
                    {
                        if n.base10_parse::<usize>()? == 0 {
                            return Err(Error::new(n.span(), "expected a positive worker count"));
                        }
                        quote::quote!(::std::num::NonZeroUsize::new(#expr))
                    } else {
                        quote::quote!((#expr).into())
                    };
                    options.extend(quote::quote! {
                        fn workers(inputs: &Self::Inputs) -> Option<::std::num::NonZeroUsize> {
                            #count
                        }
                    });
                }
                "ready" => {
                    let expr = value.parse::<syn::Expr>()?;
                    options.extend(quote::quote! {
                        fn ready(inputs: &Self::Inputs, door: impl ::std::fmt::Display)
                            -> ::std::result::Result<#run::Ready, #run::Error>
                        {
                            use #run::Signal;
                            (#expr).signal(door)
                        }
                    });
                }
                "access" => {
                    use syn::LitBool;
                    logs = value.parse::<LitBool>()?.value;
                }
                "rate" => {
                    let expr = value.parse::<syn::Expr>()?;
                    options.extend(quote::quote! {
                        const RATE: Option<#fiber::around::Rate> = Some({
                            use #fiber::around::Rate::*;
                            #expr
                        });
                    });
                }
                "cors" => {
                    let expr = value.parse::<syn::Expr>()?;
                    options.extend(quote::quote! {
                        const CORS: Option<#fiber::around::Origin> =
                            Some(#fiber::around::Origin::new(#expr));
                    });
                }
                "peers" | "body" | "coding" | "uncached" => {
                    let expr = value.parse::<syn::Expr>()?;
                    options.extend(match tag {
                        "peers" => quote::quote!(const PEERS: u32 = #expr;),
                        "body" => quote::quote!(const BODY: usize = #expr;),
                        "uncached" => quote::quote!(const UNCACHED: bool = #expr;),
                        _ => quote::quote!(
                            const PACKS: bool = {
                                assert!(
                                    matches!(#expr, #sark::Coding::Plain),
                                    "Write `coding = sark::Coding::Plain` or leave it out: gzip and brotli go together."
                                );
                                false
                            };
                        ),
                    });
                }
                _ => return Err(meta.error(format!("unknown server option `{tag}`"))),
            }
            Ok(())
        })?;
    }
    let inputs = inputs.ok_or_else(|| Error::new(name.span(), "expected inputs = Type"))?;
    let count = if listen.is_some() {
        quote::quote!({ match <Self as #run::Server>::PEERS {
            n @ 1..=7 => n as usize,
            _ => 8,
        } })
    } else {
        let n = doors.len();
        quote::quote!(#n)
    };
    let doors = match listen {
        Some(expr) => quote::quote!((#expr).into()),
        None if doors.is_empty() => {
            return Err(Error::new(
                name.span(),
                "expected listen or at least one listener",
            ));
        }
        None => quote::quote!([#(#doors),*].into()),
    };
    let is_tls = seen.iter().any(|word| {
        ["listen", "https", "h2", "h3"]
            .iter()
            .any(|door| word == door)
    });
    match (cert, secret) {
        (Some(_), Some(_)) if !is_tls => {
            return Err(Error::new(
                name.span(),
                "expected https, h2 or h3 beside cert and key, no other listener reads them",
            ));
        }
        (Some(cert), Some(key)) => options.extend(quote::quote! {
            fn cert(inputs: &Self::Inputs)
                -> Option<(::std::path::PathBuf, ::std::path::PathBuf)>
            {
                Some((#cert, #key))
            }
        }),
        (None, None) => {}
        _ => return Err(Error::new(name.span(), "expected cert and key together")),
    }
    let (logger, log) = logger(name, log, &fiber);
    let access = if logs {
        quote::quote!(Option<#fiber::around::Record<#log>>)
    } else {
        quote::quote!(())
    };
    Ok(quote::quote! {
        #logger

        impl #run::Server for #name {
            type Policy = #policy;
            type Inputs = #inputs;
            type Log = #log;
            type Access = #access;
            type Pools = #types;
            type Asks<'d> = #asks;
            #options

            fn doors(inputs: &Self::Inputs) -> ::std::vec::Vec<#sark::Listener> {
                #doors
            }

            #configs

            fn open(inputs: &Self::Inputs, #names: Self::Pools) -> #sark::Result<Self> {
                let site = Self { #(#states,)* #(#ids),* };
                #(let _ = &site.#kept;)*
                Ok(site)
            }
        }

        impl #name {
            pub fn run(inputs: #inputs) -> ::std::result::Result<(), #run::Error> {
                <Self as #run::Server>::run::<#count>(inputs)
            }
        }
    })
}
