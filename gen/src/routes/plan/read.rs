use crate::routes;

/// one argument, on its way to the code that reads it
pub(super) struct Read<'p> {
    pub(super) arg: &'p routes::Arg,
    pub(super) key: &'p str,
    pub(super) is_path: bool,
    pub(super) when: routes::plan::When,
    pub(super) slot: &'p syn::Ident,
}

impl Read<'_> {
    /// ```compile_fail
    /// #[derive(sark::Server)]
    /// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
    /// struct Site;
    /// #[sark::routes]
    /// impl Site {
    ///     #[post("/")]
    ///     fn sum(#[json(strict)] list: Vec<i64>) -> i64 { list.iter().sum() }
    /// }
    /// ```
    /// ```compile_fail
    /// #[derive(sark::Server)]
    /// #[server(h1 = "127.0.0.1:8080")]
    /// struct Site;
    /// #[sark::routes]
    /// impl Site {
    ///     #[get("/:name")]
    ///     fn hello(name: &str) -> String { name.to_owned() }
    /// }
    /// ```
    pub(super) fn write(
        self,
        plan: &mut routes::plan::Plan<'_>,
        sark: &proc_macro2::TokenStream,
    ) -> syn::Result<proc_macro2::TokenStream> {
        use crate::{
            item::{file, held, traits},
            routes::{is_str, rpc::inner},
        };
        use quote::format_ident;
        use syn::{Error, Meta, parse_quote};
        let Self {
            arg,
            key,
            is_path,
            when,
            slot,
        } = self;
        let late = when == routes::plan::When::Late;
        let req = quote::quote!(#sark::request);
        let traits = traits(&req, quote::quote!());
        let ty = &arg.ty;
        let by = quote::quote!(#req::By::<#ty>::NEW);
        let mut source = None;
        let mut status = None;
        for attr in &arg.attrs {
            if attr.path().is_ident("status") && status.is_none() {
                use syn::Expr;
                status = Some(attr.parse_args::<Expr>()?);
            } else if source.replace(attr).is_some() {
                return Err(Error::new_spanned(
                    attr,
                    "expected only one argument source",
                ));
            }
        }
        let options = source.filter(|attr| !matches!(attr.meta, Meta::Path(_)));
        let kind = match source {
            Some(a) => a.path().require_ident()?.to_string(),
            None if is_path => "path".into(),
            None => "argument".into(),
        };
        let wrong = quote::quote!(#sark::Refusal::Wrong(#req::Wrong { name: #key, cause }));
        let mut error = wrong.clone();
        if matches!(kind.as_str(), "body" | "json" | "form") {
            if let Some(attr) = options {
                return Err(Error::new_spanned(
                    attr,
                    format!("expected #[{kind}] alone, the type has the options of its members"),
                ));
            }
            plan.body.say(&req, &kind, &arg.name)?;
        }
        let is_sent = matches!(kind.as_str(), "path" | "query" | "header" | "body" | "form");
        let mut types = [Some(ty), inner(ty, "Option")].into_iter().flatten();
        if let Some(ty) = types.find(|ty| is_sent && is_str(ty)) {
            let text = "expected String or Cow<'_, str>: a text of a request may have to be decoded, it can not be lent as &str";
            return Err(Error::new_spanned(ty, text));
        }
        let read = match (kind.as_str(), source) {
            ("path", None) => {
                let part = format_ident!("__path_{key}");
                if late {
                    plan.code
                        .types
                        .extend(quote::quote!(::std::range::Range<usize>,));
                    plan.code.values.extend(quote::quote!(#part,));
                    plan.code.early.extend(quote::quote! {
                        let #part = #part.text();
                        let Some(#part) = __req.head.target.path.subslice_range(#part) else {
                            let sent = #sark::Response::send(#sark::Refusal::Bad, __out);
                            return ::std::ops::ControlFlow::Continue(sent);
                        };
                    });
                }
                let bytes = quote::quote!(&__req.head.target.path[#part]);
                plan.asks.numbers.push(if late || arg.borrows {
                    quote::quote!(false)
                } else {
                    quote::quote!(#req::By::<#ty>::NUMBER)
                });
                if late {
                    quote::quote!(#by.parse(#req::Text::new(#bytes, #req::Code::Path)))
                } else {
                    quote::quote!(#by.part(#part))
                }
            }
            ("body", _) => {
                quote::quote!(#by.parse(#req::Text::new(__req.body.get(), #req::Code::Line)))
            }
            ("json", _) => {
                error = quote::quote!(#sark::Refusal::from(cause));
                quote::quote!(__req.json())
            }
            ("form", _) => {
                error = quote::quote!(#sark::Refusal::Wrong(cause));
                quote::quote!(<#ty as #req::Formed<'_, _>>::read(__req.body.get(), #key))
            }
            ("query", Some(_)) => {
                use crate::form::derive;
                let mark = format_ident!("{}{slot}", plan.id);
                let [early, kept] = ["'r", "'_"].map(|name| {
                    use syn::Lifetime;
                    let life = Lifetime::new(name, mark.span());
                    let life = arg.borrows.then(|| quote::quote!(<#life>));
                    quote::quote!(#mark #life)
                });
                let (name, own) = (&arg.name, &arg.own);
                let item = parse_quote!(struct #early { #options #name: #own });
                plan.code.marks.extend(derive(item, false)?);
                plan.code
                    .marks
                    .extend(quote::quote!(struct #early { #name: #own }));
                error = quote::quote!(cause);
                let slots = plan.asks.slot(sark, slot, [&early, &kept], late);
                quote::quote!(<#kept as #req::Argument<'_, _>>::take(__req, #slots).map(|mark| mark.#name))
            }
            ("header", Some(attr)) => {
                use syn::LitStr;
                let name = attr.parse_args::<LitStr>()?.value().to_ascii_lowercase();
                error = quote::quote! {
                    #sark::Refusal::Wrong(#req::Wrong { name: #name, cause })
                };
                let mark = format_ident!("{}{slot}", plan.id);
                let own = &arg.own;
                let line = (
                    quote::quote!(#sark::head::Name::new(#name)),
                    quote::quote!(#own),
                );
                let held = held(sark, arg.borrows);
                let file = file(sark, &parse_quote!('r), &[line], &quote::quote!());
                plan.code.marks.extend(quote::quote! {
                    enum #mark {}
                    impl<'r> #sark::head::Fields<'r> for #mark {
                        const NUMBERS: bool = true;
                        #held
                        #file
                    }
                });
                let kind = quote::quote!(#mark);
                let slots = plan.asks.slot(sark, slot, [&kind, &kind], late);
                quote::quote!(#slots.0.take())
            }
            ("argument", None) => {
                plan.facts.peer |= late;
                let kind = quote::quote!(<#ty as #req::Argument<'_, _>>);
                let reads = quote::quote!(#kind::READS);
                plan.body.take(quote::quote!(#kind::BODY), reads);
                plan.body.write(quote::quote!(#kind::WRITES));
                plan.body.pipe(quote::quote!(#kind::PIPES));
                error = quote::quote!(cause);
                let own = &arg.own;
                let kinds = [&quote::quote!(#own), &quote::quote!(#ty)];
                let slots = plan.asks.slot(sark, slot, kinds, late);
                quote::quote!(#kind::take(__req, #slots))
            }
            _ => {
                return Err(Error::new_spanned(
                    &arg.name,
                    format!(
                        "unsupported argument source `{kind}`, expected query, header, body, json or form"
                    ),
                ));
            }
        };
        let fail = if let Some(status) = status {
            if kind != "header" {
                return Err(Error::new_spanned(
                    status,
                    "expected #[header] with #[status]",
                ));
            }
            if late {
                let error = plan.error(&quote::quote!(#sark::Error::from(#status)));
                quote::quote!(return Err(#error))
            } else {
                plan.fail(sark, &quote::quote!(#status))
            }
        } else if when == routes::plan::When::Held {
            return Ok(quote::quote!({
                #traits
                match #read {
                    Ok(value) => Ok(value),
                    Err(cause) => { let _ = &cause; Err(#error) }
                }
            }));
        } else if late && plan.facts.errors {
            quote::quote!(return Ok(Err(#error)))
        } else if late {
            quote::quote!(return Err(#error))
        } else {
            plan.fail(sark, &error)
        };
        Ok(quote::quote!({
            #traits
            match #read {
                Ok(value) => value,
                Err(cause) => { let _ = &cause; #fail }
            }
        }))
    }
}
