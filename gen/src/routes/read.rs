use crate::routes;

/// `H2C` and `H2_C` stay two names
fn title(name: &str) -> String {
    let mut result = String::new();
    for word in name.split('_') {
        let mut chars = word.chars();
        if let Some(first) = chars.next() {
            result.extend(first.to_uppercase());
            result.push_str(&chars.as_str().to_ascii_lowercase());
        }
    }
    result
}

fn layer(attr: &syn::Attribute) -> syn::Result<syn::Ident> {
    use syn::Path;
    let path: Path = attr.parse_args()?;
    let mut parts = path.segments.iter();
    if let (Some(owner), Some(method), None) = (parts.next(), parts.next(), parts.next())
        && owner.ident == "Self"
    {
        return Ok(method.ident.clone());
    }
    Err(syn::Error::new_spanned(
        path,
        "expected a layer named `Self::method`",
    ))
}

/// a word that takes no options, said once
///
/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[fallback(404)]
///     fn none() -> &'static str { "none" }
/// }
/// ```
fn word(slot: &mut bool, attr: &syn::Attribute) -> syn::Result<()> {
    use std::mem::replace;
    if replace(slot, true) || !matches!(attr.meta, syn::Meta::Path(_)) {
        return Err(syn::Error::new_spanned(
            attr,
            "expected this attribute once and without options",
        ));
    }
    Ok(())
}

/// the methods under a word of `routes`; one without a page has no layer and no coding
///
/// ```
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[sark::layer]
///     fn member() -> sark::Result<i64> { Ok(1) }
///
///     #[layer(Self::member)]
///     #[coding(Plain)]
///     #[post("/", limit = 1024, status = 201)]
///     fn save(id: i64, #[body] text: String) -> String { format!("{id} {text}") }
///
///     #[fallback]
///     fn none() -> &'static str { "none" }
/// }
/// ```
/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[sark::layer]
///     fn member() -> sark::Result<i64> { Ok(1) }
///
///     #[layer(Self::member)]
///     fn secret() -> &'static str { "secret" }
///
///     #[get("/")]
///     fn home() -> &'static str { "home" }
/// }
/// ```
/// ```compile_fail
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
/// struct Site;
/// #[sark::routes]
/// impl Site {
///     #[coding(Plain)]
///     fn text() -> &'static str { "text" }
///
///     #[get("/")]
///     fn home() -> &'static str { "home" }
/// }
/// ```
pub(super) fn pages(
    item: &mut syn::ItemImpl,
    fiber: &proc_macro2::TokenStream,
) -> syn::Result<Vec<routes::Page>> {
    use std::mem::take;
    let mut layers = Vec::new();
    for attr in take(&mut item.attrs) {
        if attr.path().is_ident("layer") {
            layers.push(layer(&attr)?);
        } else {
            item.attrs.push(attr);
        }
    }
    let mut pages = Vec::new();
    for entry in &mut item.items {
        use syn::{ImplItem, ext::IdentExt as _, parse_quote, parse_str};
        let (attrs, id, method, reply) = match entry {
            ImplItem::Const(c) => (&mut c.attrs, c.ident.clone(), None, c.ty.clone()),
            ImplItem::Fn(f) => (
                &mut f.attrs,
                f.sig.ident.clone(),
                Some(&mut f.sig),
                parse_quote!(()),
            ),
            _ => continue,
        };
        let case = title(&id.unraw().to_string());
        let case = parse_str(&case).map_err(|_error| {
            syn::Error::new(id.span(), format!("invalid name `{id}`, use a name starting with a letter after leading underscores"))
        })?;
        use crate::routes::{Kind, Place, reply::Reply};
        let kind = Kind {
            fixed: method.is_none(),
            method: method.as_ref().is_some_and(|sig| sig.receiver().is_some()),
            waits: false,
        };
        let place = Place {
            paths: Vec::new(),
            fallback: false,
            rpc: None,
            every: None,
            layers: layers.clone(),
        };
        let reply = Reply {
            ty: reply,
            still: None,
            made: None,
            status: None,
            plain: false,
        };
        let mut page = routes::Page {
            case,
            name: id,
            kind,
            args: Vec::new(),
            place,
            reply,
            limit: None,
        };
        let mut is_layer = false;
        for attr in take(attrs) {
            let Some(last) = attr.path().segments.last() else {
                continue;
            };
            match last.ident.to_string().as_str() {
                "layer" if matches!(attr.meta, syn::Meta::Path(_)) => word(&mut is_layer, &attr)?,
                "layer" => page.place.layers.push(layer(&attr)?),
                "fallback" => word(&mut page.place.fallback, &attr)?,
                "coding" if !page.reply.plain && attr.parse_args::<syn::Ident>()? == "Plain" => {
                    page.reply.plain = true;
                }
                "coding" => {
                    return Err(syn::Error::new_spanned(
                        attr,
                        "expected #[coding(Plain)] once",
                    ));
                }
                "rpc" => {
                    use crate::routes::rpc::read;
                    read(&mut page, &attr)?;
                }
                "every" => {
                    use crate::routes::every::read;
                    read(&mut page, &attr)?;
                }
                "get" | "head" | "post" | "put" | "patch" | "delete" | "options" | "route" => {
                    path(&mut page, &attr, &last.ident)?;
                }
                _ => attrs.push(attr),
            }
        }
        let is_page = page.place.fallback || !page.place.paths.is_empty();
        let is_call = is_page || page.place.rpc.is_some();
        let is_every = page.place.every.is_some();
        let is_own = page.place.layers.len() > layers.len();
        let is_plain = page.reply.plain;
        let is_async = method.as_ref().is_some_and(|sig| sig.asyncness.is_some());
        let wrong = [
            (
                is_every && !(is_async && page.kind.method),
                "expected an async method with &self for #[every]",
            ),
            (
                is_every && (is_layer || is_call || is_own || is_plain),
                "expected #[every] alone",
            ),
            (
                is_own && !is_call,
                "expected a route, fallback or RPC beside #[layer(Self::method)]",
            ),
            (
                is_plain && !is_page,
                "expected a route or fallback beside #[coding(Plain)]",
            ),
            (
                is_layer && is_call || page.place.fallback && !page.place.paths.is_empty(),
                "expected only one of layer, fallback or route",
            ),
        ];
        if let Some((_is, text)) = wrong.iter().find(|wrong| wrong.0) {
            return Err(syn::Error::new(page.name.span(), text));
        }
        if !is_layer && !is_call && !is_every {
            if is_async {
                attrs.push(parse_quote!(#[#fiber::dope_fiber::fiber(crate = #fiber::dope_fiber)]));
            }
            continue;
        }
        if let Some(sig) = method {
            use syn::ReturnType;
            page.kind.waits = sig.asyncness.is_some();
            for arg in &mut sig.inputs {
                use syn::FnArg;
                match arg {
                    FnArg::Receiver(receiver) => {
                        if page.kind.waits {
                            *receiver = parse_quote!(&'l self);
                        }
                    }
                    FnArg::Typed(input) => {
                        use crate::routes::Arg;
                        use syn::Pat;
                        if page.place.fallback || page.place.every.is_some() {
                            return Err(syn::Error::new_spanned(
                                input,
                                "expected no arguments after the receiver for #[fallback] or #[every]",
                            ));
                        }
                        let Pat::Ident(pat) = &*input.pat else {
                            return Err(syn::Error::new_spanned(
                                &input.pat,
                                "expected a named argument",
                            ));
                        };
                        let mut ty = (*input.ty).clone();
                        let mut own = ty.clone();
                        life(&mut own, &parse_quote!('r));
                        page.args.push(Arg {
                            name: pat.ident.clone(),
                            borrows: life(&mut ty, &parse_quote!('_)) != 0,
                            ty,
                            own,
                            attrs: take(&mut input.attrs),
                        });
                    }
                }
            }
            if let ReturnType::Type(_, ty) = &mut sig.output {
                use crate::is_in;
                use quote::ToTokens as _;
                let mut still = *ty.clone();
                life(&mut still, &parse_quote!('static));
                page.reply.still = (!is_in(still.to_token_stream(), "impl")).then_some(still);
                if page.kind.waits {
                    life(ty, &parse_quote!('l));
                }
                page.reply.ty = *ty.clone();
                if is_layer {
                    life(&mut page.reply.ty, &parse_quote!('_));
                } else if !page.kind.waits {
                    life(&mut page.reply.ty, &parse_quote!('l));
                }
            }
            if page.kind.waits {
                sig.generics.params.insert(0, parse_quote!('l));
                sig.inputs
                    .push(parse_quote!(fiber: &'l mut #fiber::dope_fiber::Frame));
                attrs.push(parse_quote!(#[#fiber::dope_fiber::body(crate = #fiber::dope_fiber)]));
            }
        } else {
            life(&mut page.reply.ty, &parse_quote!('static));
        }
        if is_layer {
            page.reply.made = Some(made(&page.reply.ty)?);
        }
        pages.push(page);
    }
    Ok(pages)
}

fn made(reply: &syn::Type) -> syn::Result<syn::Type> {
    use crate::routes::rpc::first;
    let made = first(reply).map(|first| first.1.clone());
    made.ok_or_else(|| {
        syn::Error::new_spanned(reply, "expected a layer return type such as Result<T, E>")
    })
}

fn path(page: &mut routes::Page, attr: &syn::Attribute, name: &syn::Ident) -> syn::Result<()> {
    use syn::{Expr, Token, punctuated::Punctuated};
    let mut paths = Vec::new();
    let mut verbs = Vec::new();
    if name != "route" {
        use quote::format_ident;
        verbs.push(format_ident!("{}", title(&name.to_string())));
    }
    for arg in attr.parse_args_with(Punctuated::<Expr, Token![,]>::parse_terminated)? {
        use syn::Lit;
        if let Expr::Lit(lit) = &arg
            && let Lit::Str(text) = &lit.lit
        {
            paths.push(text.clone());
            continue;
        }
        if let Expr::Assign(pair) = &arg
            && let Expr::Path(key) = &*pair.left
        {
            if key.path.is_ident("limit") {
                if page.limit.is_some() {
                    return Err(syn::Error::new_spanned(
                        key,
                        "expected only one limit per handler",
                    ));
                }
                page.limit = Some(*pair.right.clone());
                continue;
            }
            if key.path.is_ident("status") {
                if page.reply.status.is_some() {
                    return Err(syn::Error::new_spanned(
                        key,
                        "expected only one status per handler",
                    ));
                }
                page.reply.status = Some(*pair.right.clone());
                continue;
            }
            if key.path.is_ident("methods") {
                if !verbs.is_empty() {
                    return Err(syn::Error::new_spanned(
                        key,
                        if name == "route" {
                            "expected only one methods list"
                        } else {
                            "methods is only allowed on #[route]"
                        },
                    ));
                }
                let Expr::Array(list) = &*pair.right else {
                    return Err(syn::Error::new_spanned(
                        &pair.right,
                        "expected methods = [GET, POST, ...]",
                    ));
                };
                for value in &list.elems {
                    if let Expr::Path(verb) = value {
                        let id = verb.path.require_ident()?;
                        let word = id.to_string();
                        if matches!(
                            word.as_str(),
                            "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
                        ) {
                            verbs.push(syn::Ident::new(&title(&word), id.span()));
                            continue;
                        }
                    }
                    return Err(syn::Error::new_spanned(
                        value,
                        "expected GET, HEAD, POST, PUT, PATCH, DELETE or OPTIONS",
                    ));
                }
                continue;
            }
        }
        return Err(syn::Error::new_spanned(
            arg,
            if name == "route" {
                "expected a path string, limit = bytes, status = 201 or methods = [...]"
            } else {
                "expected a path string, limit = bytes or status = 201"
            },
        ));
    }
    if paths.is_empty() || verbs.is_empty() {
        return Err(syn::Error::new_spanned(
            attr,
            "expected a path and at least one HTTP method",
        ));
    }
    page.place
        .paths
        .extend(paths.into_iter().map(|p| (p, verbs.clone())));
    Ok(())
}

/// writes `name` for every lifetime in `ty` but `'static`, and says how many there were
fn life(ty: &mut syn::Type, name: &syn::Lifetime) -> usize {
    let mut count = 0;
    match ty {
        syn::Type::Path(path) => {
            for part in &mut path.path.segments {
                use syn::PathArguments;
                if let PathArguments::AngleBracketed(args) = &mut part.arguments {
                    for arg in &mut args.args {
                        use syn::GenericArgument;
                        match arg {
                            GenericArgument::Type(t) => count += life(t, name),
                            GenericArgument::Lifetime(l) if l.ident != "static" => {
                                count += 1;
                                *l = name.clone();
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        syn::Type::Reference(r) => {
            if r.lifetime.as_ref().is_none_or(|l| l.ident != "static") {
                r.lifetime = Some(name.clone());
            }
            count = 1 + life(&mut r.elem, name);
        }
        syn::Type::Tuple(t) => {
            for item in &mut t.elems {
                count += life(item, name);
            }
        }
        syn::Type::Slice(t) => count = life(&mut t.elem, name),
        syn::Type::Array(t) => count = life(&mut t.elem, name),
        syn::Type::Paren(t) => count = life(&mut t.elem, name),
        _ => {}
    }
    count
}
