mod door;
mod field;
mod list;
mod said;

/// the crates, by the names that the program has given them
struct Roots {
    sark: proc_macro2::TokenStream,
    fiber: proc_macro2::TokenStream,
}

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

/// its log, and the `Logger` that the words of `log` write to
fn logger(
    name: &syn::Ident,
    log: Option<&syn::Path>,
    fiber: &proc_macro2::TokenStream,
) -> [proc_macro2::TokenStream; 2] {
    use quote::format_ident;
    let home = format_ident!("__{name}");
    let root = match log.map(|log| (log.leading_colon, log.segments.first())) {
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
    [log, names]
}

/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(h1 = "127.0.0.1")]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[get("/")]
///     fn home() -> &'static str { "home" }
/// }
/// ```
/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, https = *inputs)]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[get("/")]
///     fn home() -> &'static str { "home" }
/// }
/// ```
/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(h1 = "127.0.0.1:8080", tls = dope_tls::Rustls, cert = "cert.pem", key = "key.pem")]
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
    use crate::paths;
    let [sark, fiber] = [paths::sark()?, paths::fiber()?];
    let roots = Roots { sark, fiber };
    let mut said = said::Said::default();
    let read = said.read(&item.attrs, &roots);
    let own = read.and_then(|()| Own::new(&item, &said, &roots));
    Ok(match own {
        Ok(own) => own.write(&item.ident, &said, &roots),
        Err(fault) => {
            let fault = fault.into_compile_error();
            let blank = Own::blank(&item, &said, &roots).write(&item.ident, &said, &roots);
            quote::quote!(#fault #blank)
        }
    })
}

/// what a server has of its own, as code
struct Own {
    list: list::List,
    options: proc_macro2::TokenStream,
    /// how many at the most, and all of them
    doors: [proc_macro2::TokenStream; 2],
    open: proc_macro2::TokenStream,
    /// the type of its inputs, what `run` takes and what it gives on
    inputs: [proc_macro2::TokenStream; 3],
}

impl Own {
    fn new(item: &syn::DeriveInput, said: &said::Said, roots: &Roots) -> syn::Result<Self> {
        use syn::Error;
        let name = &item.ident;
        let syn::Data::Struct(data) = &item.data else {
            return Err(Error::new(name.span(), "expected a server struct"));
        };
        for key in ["state", "resource"] {
            use crate::item::stray;
            stray(&item.attrs, key, "a field")?;
        }
        let mut states = Vec::new();
        let mut parts = Vec::new();
        for item in &data.fields {
            use crate::server::field::Field;
            match Field::read(item)? {
                Field::State(value) => states.push(value),
                Field::Resource(item) => parts.push(*item),
            }
        }
        if said.inputs.is_none()
            && let Some(word) = reader(item)
        {
            let text = "expected inputs = Type in #[server], this reads from it";
            return Err(Error::new(word.span(), text));
        }
        let fiber = &roots.fiber;
        let Some(doors) = said.doors.write(&quote::quote!(#fiber::run)) else {
            const DOOR: &str = r#"expected a door, as in #[server(h1 = "127.0.0.1:8080")]"#;
            let server = item
                .attrs
                .iter()
                .find(|attr| attr.path().is_ident("server"));
            return Err(match server {
                Some(attr) => Error::new_spanned(attr, DOOR),
                None => Error::new(name.span(), DOOR),
            });
        };
        let mut options = said.options.clone();
        let door = said.word(&["https", "h2", "h3"]);
        use crate::server::said::Secret;
        let Secret { tls, files } = &said.secret;
        match (said.word(&["tls", "cert", "key"]), tls, files) {
            (None, ..) => {
                if let Some(word) = door {
                    let text = format!(
                        "expected tls, cert and key beside {word}, as in tls = dope_tls::Rustls"
                    );
                    return Err(Error::new(word.span(), text));
                }
            }
            (Some(word), Some(_), [Some(_), Some(_)])
                if door.or(said.word(&["listen"])).is_none() =>
            {
                let text = "expected https, h2 or h3 beside tls, cert and key, no other listener reads them";
                return Err(Error::new(word.span(), text));
            }
            (_, Some(_), [Some(cert), Some(key)]) => options.extend(quote::quote! {
                fn cert(inputs: &Self::Inputs)
                    -> Option<(::std::path::PathBuf, ::std::path::PathBuf)>
                {
                    Some((#cert, #key))
                }
            }),
            (Some(word), ..) => {
                let text = "expected tls, cert and key together, as in tls = dope_tls::Rustls";
                return Err(Error::new(word.span(), text));
            }
        }
        let ids: Vec<_> = parts.iter().map(|part| &part.id).collect();
        let kept = ids.iter().filter(|id| {
            use crate::is_in;
            let name = id.to_string();
            states.iter().any(|state| is_in(state.clone(), &name))
        });
        let open = quote::quote! {
            let site = Self { #(#states,)* #(#ids),* };
            #(let _ = &site.#kept;)*
            Ok(site)
        };
        Ok(Self {
            list: list::List::new(&parts, fiber),
            options,
            doors,
            open,
            inputs: inputs(said, false),
        })
    }

    /// says nothing and is never opened: it stands beside a fault, or each page would find one of its own
    fn blank(item: &syn::DeriveInput, said: &said::Said, roots: &Roots) -> Self {
        let never = quote::quote!(::std::unreachable!());
        Self {
            list: list::List::new(&[], &roots.fiber),
            options: proc_macro2::TokenStream::new(),
            doors: [quote::quote!(1), never.clone()],
            open: never,
            inputs: inputs(said, reader(item).is_some()),
        }
    }

    fn write(
        &self,
        name: &syn::Ident,
        said: &said::Said,
        roots: &Roots,
    ) -> proc_macro2::TokenStream {
        let Roots { sark, fiber } = roots;
        let list::List {
            types, asks, names, ..
        } = &self.list;
        let configs = self.list.configs();
        let Self { options, open, .. } = self;
        let ([count, doors], [inputs, takes, gives]) = (&self.doors, &self.inputs);
        let run = quote::quote!(#fiber::run);
        let policy = match &said.policy {
            Some(policy) => quote::quote!(#policy),
            None => quote::quote!(#run::Public),
        };
        let tls = match &said.secret.tls {
            Some(tls) => quote::quote!(#tls),
            None => quote::quote!(()),
        };
        let has = |words: &[&str]| said.word(words).is_some();
        let alt = has(&["tls"]) && (has(&["listen"]) || has(&["h3"]) && has(&["https", "h2"]));
        let alt = alt.then(|| {
            quote::quote!(
                const ALT: bool = true;
            )
        });
        let [log, logger] = logger(name, said.log.as_ref(), fiber);
        let access = if said.logs {
            quote::quote!(Option<#fiber::around::Record<#log>>)
        } else {
            quote::quote!(())
        };
        quote::quote! {
            #logger

            impl #run::Server for #name {
                type Policy = #policy;
                type Tls = #tls;
                type Inputs = #inputs;
                type Log = #log;
                type Access = #access;
                type Pools = #types;
                type Asks<'d> = #asks;
                #alt
                #options

                fn doors(inputs: &Self::Inputs) -> ::std::vec::Vec<#sark::Listener> {
                    #doors
                }

                #configs

                fn open(inputs: &Self::Inputs, #names: Self::Pools) -> #sark::Result<Self> {
                    #open
                }
            }

            impl #name {
                pub fn run(#takes) -> ::std::result::Result<(), #run::Error> {
                    <Self as #run::Server>::run::<#count>(#gives)
                }
            }
        }
    }
}

/// their type, what `run` takes, what it gives on; read without a type: something of any type is given
fn inputs(said: &said::Said, is_read: bool) -> [proc_macro2::TokenStream; 3] {
    let none = quote::quote!(());
    match &said.inputs {
        Some(ty) => [
            quote::quote!(#ty),
            quote::quote!(inputs: #ty),
            quote::quote!(inputs),
        ],
        None if is_read => [none.clone(), quote::quote!(_: impl Sized), none],
        None => [none.clone(), proc_macro2::TokenStream::new(), none],
    }
}

/// where a value of a server first reads its inputs
fn reader(item: &syn::DeriveInput) -> Option<syn::Ident> {
    use quote::ToTokens as _;
    let fields = match &item.data {
        syn::Data::Struct(data) => Some(&data.fields),
        _ => None,
    };
    let fields = fields.into_iter().flatten().flat_map(|field| &field.attrs);
    let mut attrs = item.attrs.iter().chain(fields);
    attrs.find_map(|attr| {
        use crate::seek;
        seek(attr.to_token_stream(), "inputs")
    })
}
