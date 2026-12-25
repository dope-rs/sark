use crate::routes;

pub(super) struct Rpc {
    pub(super) grpc: proc_macro2::TokenStream,
    pub(super) method: syn::Expr,
    pub(super) path: proc_macro2::TokenStream,
    pub(super) item: Option<syn::Type>,
    input: syn::Type,
}

#[derive(Default)]
pub(super) struct Calls {
    pub(super) checks: proc_macro2::TokenStream,
    pub(super) paths: Vec<proc_macro2::TokenStream>,
    pub(super) pages: Vec<proc_macro2::TokenStream>,
    grpc: Option<proc_macro2::TokenStream>,
}

pub(super) fn read(page: &mut routes::Page, attr: &syn::Attribute) -> syn::Result<()> {
    use syn::{Token, punctuated::Punctuated};
    let mut args = attr
        .parse_args_with(Punctuated::<syn::Expr, Token![,]>::parse_terminated)?
        .into_iter();
    if page.place.rpc.is_some() || args.len() == 0 {
        return Err(syn::Error::new_spanned(attr, "Expected one RPC method."));
    }
    page.place.rpc = args.next();
    for expr in args {
        if let syn::Expr::Assign(pair) = expr
            && let syn::Expr::Path(key) = *pair.left
            && key.path.is_ident("limit")
            && page.limit.is_none()
        {
            page.limit = Some(*pair.right);
        } else {
            return Err(syn::Error::new_spanned(attr, "Expected limit = bytes."));
        }
    }
    Ok(())
}

/// the first type between `<` and `>`, and the name in front of them
pub(super) fn first(ty: &syn::Type) -> Option<(&syn::Ident, &syn::Type)> {
    use syn::{GenericArgument, PathArguments};
    if let syn::Type::Path(path) = ty
        && let Some(last) = path.path.segments.last()
        && let PathArguments::AngleBracketed(parts) = &last.arguments
        && let Some(GenericArgument::Type(item)) = parts.args.first()
    {
        return Some((&last.ident, item));
    }
    None
}

pub(super) fn inner<'a>(ty: &'a syn::Type, name: &str) -> Option<&'a syn::Type> {
    first(ty)
        .filter(|first| first.0 == name)
        .map(|first| first.1)
}

impl Calls {
    pub(super) fn add(
        &mut self,
        names: &routes::Names,
        page: &routes::Page,
        chain: &[&routes::Page],
    ) -> syn::Result<Option<Rpc>> {
        let Some(method) = &page.place.rpc else {
            return Ok(None);
        };
        let grpc = match &self.grpc {
            Some(grpc) => grpc.clone(),
            None => {
                use crate::paths::find;
                self.grpc.insert(find("sark-grpc")?).clone()
            }
        };
        let mut item = None;
        let mut input = None;
        for arg in &page.args {
            let ty = &arg.ty;
            if !arg.attrs.is_empty() || arg.maker(chain).is_some() {
                continue;
            }
            let (slot, ty) = match inner(ty, "Sender") {
                Some(ty) => (&mut item, ty),
                None => (&mut input, ty),
            };
            if slot.replace(ty.clone()).is_some() {
                return Err(syn::Error::new_spanned(
                    ty,
                    "An RPC has one request and at most one Sender.",
                ));
            }
        }
        let input =
            input.ok_or_else(|| syn::Error::new_spanned(method, "Expected a request message."))?;
        if !page.kind.waits && (item.is_some() || inner(&input, "Streaming").is_some()) {
            return Err(syn::Error::new_spanned(
                method,
                "A streaming RPC must be async.",
            ));
        }
        let reply = &page.reply.ty;
        self.checks.extend(match &item {
            Some(item) => quote::quote! {
                const _: () = {
                    let _: &#grpc::Method<#input, #grpc::Streaming<#item>, _, _> = &#method;
                };
            },
            None => quote::quote! {
                const _: () = #grpc::Method::<#input, _, _, _>::serves::<#reply, _>(&#method);
            },
        });
        use quote::format_ident;
        let path = quote::quote!((#method).path);
        self.paths.push(path.clone());
        let id = format_ident!("{}{}Rpc", names.route, page.case);
        self.pages.push(quote::quote!(return __visit.page(#id);));
        Ok(Some(Rpc {
            grpc,
            method: method.clone(),
            path,
            item,
            input,
        }))
    }

    /// is a path one of theirs, numbered from `first` on; behind a `front` only those that begin with it
    pub(super) fn asked(&self, first: usize, front: Option<&str>) -> proc_macro2::TokenStream {
        let paths = (first..).zip(&self.paths).map(|(at, path)| {
            let begins = front.map(|front| {
                use proc_macro2::Literal;
                let bytes = front.bytes().map(Literal::byte_character);
                quote::quote!(const { matches!(#path.as_bytes(), [#(#bytes,)* ..]) } &&)
            });
            quote::quote!(if #begins path == const { #path.as_bytes() } { break 'at #at; })
        });
        paths.collect()
    }

    pub(super) fn miss(&self) -> Option<proc_macro2::TokenStream> {
        let grpc = self.grpc.as_ref()?;
        Some(quote::quote!(__visit.page(#grpc::Missing)))
    }
}

impl Rpc {
    pub(super) fn frame(
        &self,
        names: &routes::Names,
        log: &proc_macro2::TokenStream,
        limit: &proc_macro2::TokenStream,
    ) -> (
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
    ) {
        let routes::Names {
            sark, fiber, app, ..
        } = names;
        let Self {
            grpc, path, input, ..
        } = self;
        let open = quote::quote! {
            let (__call, __time) = match #grpc::Call::open(
                C::WIRE, __req.body, __slots, #limit,
            ) {
                Ok(open) => open,
                Err(refused) => {
                    let sent = #sark::Response::send(refused, __out);
                    return ::std::ops::ControlFlow::Continue(sent.told::<#log>(#path));
                }
            };
        };
        let refuse = quote::quote! {
            fn late(head: &#sark::head::Head<'_>) -> ::std::result::Result<(), #sark::Refusal> {
                #grpc::Call::admit(head)
            }

            fn refuse<C: #sark::reply::Carrier>(
                _: &mut #fiber::Host<'d, #app>, _: &#sark::request::Request<'_>,
                refusal: #sark::Refusal, out: #sark::reply::Out<'_, C>,
            ) -> #sark::reply::Sent {
                let refused = #grpc::Refused::new(C::WIRE, refusal);
                #sark::Response::send(refused, out).told::<#log>(#path)
            }
        };
        let most = quote::quote! {
            if <#input as #grpc::Input>::READS { usize::MAX } else { #limit + #grpc::Call::HEAD }
        };
        (open, refuse, most)
    }

    pub(super) fn reply(
        &self,
        sark: &proc_macro2::TokenStream,
        reply: &proc_macro2::TokenStream,
        out: &proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        let Self { grpc, method, .. } = self;
        match self.item {
            Some(_) => quote::quote!(#sark::Response::send(#grpc::End::end(#reply), #out)),
            None => quote::quote!((#method).send(#reply, #out)),
        }
    }
}
