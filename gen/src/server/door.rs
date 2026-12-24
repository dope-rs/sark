use syn::meta;

/// where a server listens: single doors, or a list that is known when it starts
#[derive(Default)]
pub(super) struct Doors {
    single: Vec<proc_macro2::TokenStream>,
    listen: Option<proc_macro2::TokenStream>,
}

impl Doors {
    pub(super) fn add(
        &mut self,
        tag: &str,
        meta: &meta::ParseNestedMeta<'_>,
        sark: &proc_macro2::TokenStream,
    ) -> syn::Result<()> {
        use crate::server::owned;
        if self.listen.is_some() || tag == "listen" && !self.single.is_empty() {
            let text =
                "cannot combine listen with individual listeners (h1, h2c, h2, h3, https or unix)";
            return Err(meta.error(text));
        }
        let expr = meta.value()?.parse::<syn::Expr>()?;
        let kind = match tag {
            "listen" => {
                self.listen = Some(owned(&expr));
                return Ok(());
            }
            "unix" => {
                let path = owned(&expr);
                self.single
                    .push(quote::quote!(#sark::Listener::Unix((#path).into())));
                return Ok(());
            }
            "h1" => quote::quote!(Http),
            "h2c" => quote::quote!(H2c),
            "h2" => quote::quote!(H2),
            "h3" => quote::quote!(H3),
            _ => quote::quote!(Https),
        };
        let address = address(tag, &expr)?;
        self.single
            .push(quote::quote!(#sark::Listener::#kind(#address)));
        Ok(())
    }

    /// how many there are at the most, and all of them
    pub(super) fn write(
        &self,
        run: &proc_macro2::TokenStream,
    ) -> Option<[proc_macro2::TokenStream; 2]> {
        if let Some(list) = &self.listen {
            let count = quote::quote!({ match <Self as #run::Server>::PEERS {
                n @ 1..=7 => n as usize,
                _ => 8,
            } });
            return Some([count, quote::quote!((#list).into())]);
        }
        let single = &self.single;
        let count = single.len();
        (count != 0).then(|| [quote::quote!(#count), quote::quote!([#(#single),*].into())])
    }
}

/// an address in letters is judged here and stands in the program as numbers
fn address(tag: &str, expr: &syn::Expr) -> syn::Result<proc_macro2::TokenStream> {
    use std::net::SocketAddr;
    let syn::Expr::Lit(literal) = expr else {
        return Ok(quote::quote!(#expr));
    };
    use syn::Lit;
    let address = match &literal.lit {
        Lit::Str(text) => {
            use std::net::Ipv4Addr;
            let text = text.value();
            match text.strip_prefix("localhost:").map(str::parse) {
                Some(port) => port.ok().map(|port| (Ipv4Addr::LOCALHOST, port).into()),
                None => text.parse().ok(),
            }
        }
        _ => None,
    };
    let net = quote::quote!(::std::net);
    match address {
        Some(SocketAddr::V4(address)) => {
            let (ip, port) = (address.ip().octets(), address.port());
            Ok(quote::quote! {
                #net::SocketAddr::V4(#net::SocketAddrV4::new(#net::Ipv4Addr::new(#(#ip),*), #port))
            })
        }
        Some(SocketAddr::V6(address)) => {
            let (ip, port) = (address.ip().segments(), address.port());
            let (flow, scope) = (address.flowinfo(), address.scope_id());
            Ok(quote::quote! {
                #net::SocketAddr::V6(#net::SocketAddrV6::new(
                    #net::Ipv6Addr::new(#(#ip),*), #port, #flow, #scope,
                ))
            })
        }
        None => {
            use syn::Error;
            let text = format!(
                "expected an IP address or localhost, and a port: {tag} = \"127.0.0.1:8080\""
            );
            Err(Error::new_spanned(expr, text))
        }
    }
}
