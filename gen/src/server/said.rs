use crate::server::{self, door};
use syn::meta;

const SERVER: &[&str] = &[
    "inputs", "h1", "h2c", "h2", "h3", "https", "unix", "listen", "tls", "cert", "key", "policy",
    "log", "workers", "peers", "ready",
];
const HTTP: &[&str] = &[
    "access",
    "worker_rate",
    "cors",
    "uncached",
    "body",
    "coding",
];

/// how a server is kept secret
#[derive(Default)]
pub(super) struct Secret {
    /// who makes its TLS
    pub(super) tls: Option<syn::Type>,
    /// `cert` and `key`
    pub(super) files: [Option<proc_macro2::TokenStream>; 2],
}

/// what the attributes of a server say
#[derive(Default)]
pub(super) struct Said {
    pub(super) inputs: Option<syn::Type>,
    pub(super) policy: Option<syn::Type>,
    pub(super) log: Option<syn::Path>,
    /// is there a line for each request
    pub(super) logs: bool,
    pub(super) doors: door::Doors,
    pub(super) secret: Secret,
    /// the constants and functions that all others become
    pub(super) options: proc_macro2::TokenStream,
    seen: Vec<syn::Ident>,
}

impl Said {
    /// one fault does not hide the others, nor what is right beside it
    pub(super) fn read(
        &mut self,
        attrs: &[syn::Attribute],
        roots: &server::Roots,
    ) -> syn::Result<()> {
        let mut faults: Option<syn::Error> = None;
        for attr in attrs {
            let is_http = attr.path().is_ident("http");
            if !is_http && !attr.path().is_ident("server") {
                continue;
            }
            let read = attr.parse_nested_meta(|meta| {
                use syn::Token;
                let Err(fault) = self.option(&meta, is_http, roots) else {
                    return Ok(());
                };
                match &mut faults {
                    Some(faults) => faults.combine(fault),
                    None => faults = Some(fault),
                }
                while !meta.input.is_empty() && !meta.input.peek(Token![,]) {
                    use proc_macro2::TokenTree;
                    meta.input.parse::<TokenTree>()?;
                }
                Ok(())
            });
            faults = faults.or(read.err());
        }
        faults.map_or(Ok(()), Err)
    }

    /// where the first of these words stands
    pub(super) fn word(&self, words: &[&str]) -> Option<&syn::Ident> {
        self.seen
            .iter()
            .find(|seen| words.iter().any(|word| *seen == word))
    }

    fn option(
        &mut self,
        meta: &meta::ParseNestedMeta<'_>,
        is_http: bool,
        roots: &server::Roots,
    ) -> syn::Result<()> {
        use crate::item::once;
        let word = once(meta, &mut self.seen)?;
        let tag = word.as_str();
        let (own, other, place) = if is_http {
            (HTTP, SERVER, "#[server]")
        } else {
            (SERVER, HTTP, "#[http]")
        };
        if other.contains(&tag) {
            return Err(meta.error(format!("expected `{tag}` in {place}")));
        }
        if !own.contains(&tag) {
            let (last, words) = own.split_last().unwrap_or((&"", own));
            let words = words.join(", ");
            return Err(meta.error(format!("expected one of {words} or {last}")));
        }
        let server::Roots { sark, fiber } = roots;
        let run = quote::quote!(#fiber::run);
        match tag {
            "inputs" => self.inputs = Some(meta.value()?.parse()?),
            "policy" => self.policy = Some(meta.value()?.parse()?),
            "tls" => self.secret.tls = Some(meta.value()?.parse()?),
            "log" => self.log = Some(meta.value()?.parse()?),
            "access" => {
                use syn::LitBool;
                self.logs = meta.value()?.parse::<LitBool>()?.value;
            }
            "h1" | "h2c" | "h2" | "h3" | "https" | "unix" | "listen" => {
                self.doors.add(tag, meta, sark)?;
            }
            "cert" | "key" => {
                use crate::server::owned;
                let file = owned(&meta.value()?.parse()?);
                self.secret.files[usize::from(tag == "key")] = Some(quote::quote!((#file).into()));
            }
            _ => {
                let expr = meta.value()?.parse::<syn::Expr>()?;
                self.options.extend(match tag {
                    "workers" => {
                        let count = workers(&expr)?;
                        quote::quote! {
                            fn workers(inputs: &Self::Inputs) -> Option<::std::num::NonZeroUsize> {
                                #count
                            }
                        }
                    }
                    "ready" => quote::quote! {
                        fn ready(inputs: &Self::Inputs, door: impl ::std::fmt::Display)
                            -> ::std::result::Result<#run::Ready, #run::Error>
                        {
                            use #run::Signal;
                            (#expr).signal(door)
                        }
                    },
                    "worker_rate" => quote::quote! {
                        const RATE: Option<#run::Rate> = {
                            const RATE: #run::Rate = #expr;
                            Some(RATE)
                        };
                    },
                    "cors" => quote::quote! {
                        const CORS: Option<#fiber::around::Origin> =
                            Some(#fiber::around::Origin::new(#expr));
                    },
                    "peers" => quote::quote!(const PEERS: u32 = #expr;),
                    "body" => quote::quote!(const BODY: usize = #expr;),
                    "uncached" => quote::quote!(const UNCACHED: bool = #expr;),
                    _ => quote::quote! {
                        const PACKS: bool = {
                            assert!(
                                matches!(#expr, #sark::Coding::Plain),
                                "Write `coding = sark::Coding::Plain` or leave it out: gzip and brotli go together."
                            );
                            false
                        };
                    },
                });
            }
        }
        Ok(())
    }
}

fn workers(expr: &syn::Expr) -> syn::Result<proc_macro2::TokenStream> {
    use syn::Lit;
    if let syn::Expr::Lit(literal) = expr
        && let Lit::Int(count) = &literal.lit
    {
        if count.base10_parse::<usize>()? == 0 {
            return Err(syn::Error::new(
                count.span(),
                "expected a positive worker count",
            ));
        }
        return Ok(quote::quote!(::std::num::NonZeroUsize::new(#expr)));
    }
    Ok(quote::quote!((#expr).into()))
}
