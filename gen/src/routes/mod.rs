mod every;
mod held;
mod job;
mod plan;
mod read;
mod reply;
mod rpc;
mod spell;
mod tree;

/// how the author wrote it: a constant, a method, an `async` one
#[derive(Clone, Copy)]
struct Kind {
    fixed: bool,
    method: bool,
    waits: bool,
}

/// where it stands, and what stands before it
struct Place {
    paths: Vec<(syn::LitStr, Vec<syn::Ident>)>,
    fallback: bool,
    rpc: Option<syn::Expr>,
    every: Option<syn::Expr>,
    layers: Vec<syn::Ident>,
}

/// one method or constant of the author that answers
struct Page {
    name: syn::Ident,
    case: syn::Ident,
    kind: Kind,
    args: Vec<Arg>,
    place: Place,
    reply: reply::Reply,
    limit: Option<syn::Expr>,
}

impl Page {
    fn route(&self) -> String {
        let Some((path, verbs)) = self.place.paths.first() else {
            return "*".into();
        };
        let verb = verbs.first().map(|verb| verb.to_string().to_uppercase());
        format!("{} {}", verb.unwrap_or_default(), path.value())
    }

    fn has_body(&self) -> bool {
        let mut verbs = self.place.paths.iter().flat_map(|path| &path.1);
        self.place.rpc.is_some() || verbs.any(|verb| verb != "Get" && verb != "Head")
    }

    fn is_text(&self) -> bool {
        self.kind.fixed && is_str(&self.reply.ty) && self.reply.status.is_none()
    }

    /// a route, a fallback or an RPC, no layer and no job
    fn is_asked(&self) -> bool {
        self.place.fallback || self.place.rpc.is_some() || !self.place.paths.is_empty()
    }
}

/// `&str`, for however long
fn is_str(ty: &syn::Type) -> bool {
    matches!(ty, syn::Type::Reference(text)
        if matches!(&*text.elem, syn::Type::Path(name) if name.path.is_ident("str")))
}

struct Arg {
    name: syn::Ident,
    ty: syn::Type,
    own: syn::Type,
    attrs: Vec<syn::Attribute>,
    borrows: bool,
}

enum Source {
    Plain,
    Whole,
}

impl Arg {
    fn maker(&self, layers: &[&Page]) -> Option<usize> {
        use quote::ToTokens as _;
        let text = |ty: &syn::Type| ty.to_token_stream().to_string();
        let own = self.attrs.is_empty().then(|| text(&self.ty))?;
        let is_made = |page: &&Page| page.reply.made.as_ref().is_some_and(|ty| text(ty) == own);
        layers.iter().rposition(is_made)
    }

    fn source(&self, is_path: bool) -> Source {
        let is_plain =
            |attr: &syn::Attribute| attr.path().is_ident("query") || attr.path().is_ident("header");
        let is_code = |attr: &syn::Attribute| attr.path().is_ident("status");
        if is_path || self.attrs.iter().any(is_plain) && !self.attrs.iter().any(is_code) {
            Source::Plain
        } else {
            Source::Whole
        }
    }
}

struct Names {
    sark: proc_macro2::TokenStream,
    fiber: proc_macro2::TokenStream,
    app: syn::Ident,
    route: syn::Ident,
    job: syn::Ident,
    held: syn::Ident,
    server: proc_macro2::TokenStream,
    log: proc_macro2::TokenStream,
}

impl Names {
    /// the states of a job, seen from inside
    fn view(&self) -> syn::Ident {
        quote::format_ident!("{}Case", self.app)
    }

    fn page(&self, case: &syn::Ident) -> syn::Ident {
        quote::format_ident!("{}{case}", self.route)
    }

    fn told(&self) -> proc_macro2::TokenStream {
        let Self {
            fiber, server, log, ..
        } = self;
        quote::quote!(<#server::Access as #fiber::around::Access<#log>>::ON)
    }

    /// an answer where there is no page for it
    fn miss(&self, refusal: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
        let Self { sark, app, .. } = self;
        let around = quote::quote!(<#app as #sark::App<'d>>::Around);
        quote::quote! {
            <#around as #sark::Around<'d, #app>>::miss(__visit, #sark::Refusal::#refusal)
        }
    }

    /// ```compile_fail
    /// #[derive(sark::Server)]
    /// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
    /// struct Site;
    /// #[sark::routes]
    /// impl Site {
    ///     #[get("/", limit = 1024)]
    ///     fn home() -> &'static str { "home" }
    /// }
    /// ```
    fn sheet(
        &self,
        (layers, page): (&[&Page], &Page),
        case: &syn::Ident,
        captures: &[String],
        rpc: Option<rpc::Rpc>,
        (jobs, helds): (&mut job::Jobs, &mut held::Helds),
    ) -> syn::Result<proc_macro2::TokenStream> {
        use crate::routes::plan::Plan;
        let Self {
            sark,
            fiber,
            app,
            server,
            log,
            ..
        } = self;
        let id = self.page(case);
        let mut own = None;
        let mut fields = None;
        let mut scope = quote::quote!(<'d>);
        if !captures.is_empty() {
            own = Some(quote::quote!(<'a>));
            scope = quote::quote!(<'d, 'a>);
            let types = captures
                .iter()
                .map(|_name| quote::quote!(#sark::request::Part<'a>));
            fields = Some(quote::quote!((#(#types),*)));
        }
        let text = match &rpc {
            Some(rpc) => rpc.path.clone(),
            None => {
                let route = page.route();
                quote::quote!(#route)
            }
        };
        let mut most = page
            .limit
            .as_ref()
            .map_or_else(|| quote::quote!(#server::BODY), |n| quote::quote!(#n));
        let mut plan = Plan::new(log, &id, &text, &most, rpc);
        let waits = page.kind.waits || layers.iter().any(|p| p.kind.waits);
        let run = plan.build(self, (layers, page), captures, waits)?;
        let [reads, writes] = [plan.body.reads(plan.facts.guarded), plan.body.writes()];
        let pipes = plan.body.pipes();
        let mut asks = quote::quote!(false);
        let [seat, start] = if waits {
            if let Some(ty) = &page.reply.still
                && plan.rpc.is_none()
            {
                asks = quote::quote!(<#ty as #sark::Response<_>>::ASKS);
            }
            jobs.add(self, (page, case), &plan, run.clone(), &asks)
        } else {
            let sent = match &plan.rpc {
                Some(rpc) => rpc.reply(sark, &run, &quote::quote!(__out)),
                None if page.is_text() => {
                    quote::quote!(__out.whole(const { &#sark::reply::Whole::new(#run) }))
                }
                None => {
                    let out = page.reply.out(sark, &quote::quote!(__out));
                    quote::quote!(#sark::Response::send(#run, #out))
                }
            };
            let sent = quote::quote!(::std::ops::ControlFlow::Continue(#sent.told::<#log>(#text)));
            [proc_macro2::TokenStream::new(), sent]
        };
        let body = plan.body.kind(sark);
        let mut packs = quote::quote!(#server::PACKS);
        if page.reply.plain {
            packs = quote::quote!(false);
        } else if page.is_text() {
            packs.extend(quote::quote!(&& (#run).len() >= #sark::reply::Offer::LEAST));
        }
        let mut echoes = proc_macro2::TokenStream::new();
        if let Some(ty) = &page.reply.still
            && plan.rpc.is_none()
        {
            echoes = quote::quote! {
                const ECHOES: bool = <#ty as #sark::Response<_>>::ECHOES;
            };
        }
        let mut open = proc_macro2::TokenStream::new();
        let mut refuse = proc_macro2::TokenStream::new();
        if let Some(rpc) = &plan.rpc {
            packs = quote::quote!(false);
            (open, refuse, most) = rpc.frame(self, log, &most);
        }
        let args = &plan.code.early;
        let (wants, lines) = plan.asks.write(plan.rpc.as_ref());
        let holds = if captures.is_empty() {
            helds.add(self, (layers, page), case)
        } else {
            proc_macro2::TokenStream::new()
        };
        let is_open = page
            .place
            .paths
            .iter()
            .any(|(path, _verbs)| path.value().contains("/:"));
        let numbers = &plan.asks.numbers;
        let opens = is_open.then(|| {
            quote::quote! {
                const OPEN: bool = {
                    use #sark::request::Word as _;
                    #sark::request::Keys::is_near::<#app, #id #own>() #(&& #numbers)*
                };
            }
        });
        let mut bounds = proc_macro2::TokenStream::new();
        if page.limit.is_some() {
            bounds.extend(quote::quote! {
                assert!(
                    shape.body.is_some() || shape.reads || shape.pipes,
                    "Leave `limit` out where no body is taken."
                );
            });
        }
        if !waits {
            bounds.extend(quote::quote! {
                assert!(!shape.has_flow(), "Make a handler async that takes a part of the message.");
            });
        }
        bounds.extend(page.reply.bounds(sark)?);
        let marks = &plan.code.marks;
        let slots = captures.iter().map(|n| quote::format_ident!("__path_{n}"));
        let bind = (!captures.is_empty()).then(|| quote::quote!((#(#slots),*)));
        let code = quote::quote! {
            const SHAPE: #sark::Shape = {
                let shape = #sark::Shape {
                    body: #body, most: #most, packs: #packs, reads: #reads, writes: #writes,
                    pipes: #pipes, terms: #asks,
                };
                #bounds
                shape
            };
            const ROUTE: &'static str = #text;
            const WAITS: bool = #waits;
            #opens
            #echoes

            type Held = <<#id #own as #sark::Page<'d, #app>>::Asks<'static>
                as #sark::head::Fields<'static>>::Held;
            type Asks<'r> = #wants;

            #holds

            #refuse

            fn call<'w, 'r, 'o, C: #sark::reply::Carrier>(
                self, __host: &mut #fiber::Host<'d, #app>,
                __seat: impl Into<Option<#sark::Seat<'w, 'd, <#app as #sark::App<'d>>::Work>>>,
                __req: &#sark::request::Request<'r>,
                #lines: <#wants as #sark::head::Fields<'r>>::Slots,
                __out: #sark::reply::Out<'o, C>,
            ) -> ::std::ops::ControlFlow<#sark::Wait, #sark::reply::Sent> where 'd: 'w {
                let __app = __host.app;
                let #id #bind = self;
                #open
                #seat
                #args
                #start
            }
        };
        let code = named(code, app);
        Ok(quote::quote! {
            #marks
            #[derive(Clone, Copy)]
            struct #id #own #fields;
            impl #scope #sark::Page<'d, #app> for #id #own { #code }
        })
    }
}

fn named(tokens: proc_macro2::TokenStream, app: &syn::Ident) -> proc_macro2::TokenStream {
    use proc_macro2::TokenTree;
    tokens
        .into_iter()
        .map(|token| match token {
            TokenTree::Ident(id) if id == "Self" => TokenTree::Ident(app.clone()),
            TokenTree::Group(group) => {
                use proc_macro2::Group;
                let mut inner = Group::new(group.delimiter(), named(group.stream(), app));
                inner.set_span(group.span());
                TokenTree::Group(inner)
            }
            token => token,
        })
        .collect()
}

/// what an `impl` serves; beside a fault it has no page, or its server would find a fault of its own
pub(super) fn expand(mut item: syn::ItemImpl) -> syn::Result<proc_macro2::TokenStream> {
    use crate::paths;
    let syn::Type::Path(ty) = &*item.self_ty else {
        return Err(syn::Error::new_spanned(
            &item.self_ty,
            "expected an application name",
        ));
    };
    let app = ty.path.require_ident()?.clone();
    let sark = paths::sark()?;
    let fiber = paths::fiber()?;
    let server = quote::quote!(<#app as #fiber::run::Server>);
    let names = Names {
        sark,
        fiber,
        route: quote::format_ident!("{app}Route"),
        job: quote::format_ident!("{app}Job"),
        held: quote::format_ident!("{app}Held"),
        log: quote::quote!(#server::Log),
        server,
        app,
    };
    let code = read::pages(&mut item, &names.fiber).and_then(|pages| {
        if !pages.iter().any(Page::is_asked) {
            let text = "expected at least one route, fallback or RPC";
            return Err(syn::Error::new(names.app.span(), text));
        }
        write(&names, &pages)
    });
    Ok(match code {
        Ok(code) => quote::quote!(#item #code),
        Err(fault) => {
            let (fault, none) = (fault.into_compile_error(), write(&names, &[])?);
            quote::quote!(#fault #none)
        }
    })
}

/// the application of these pages
fn write(names: &Names, pages: &[Page]) -> syn::Result<proc_macro2::TokenStream> {
    use crate::routes::{rpc::Calls, tree::Tree};
    let Names {
        sark,
        fiber,
        app,
        job,
        server,
        ..
    } = names;
    let mut tree = Tree::default();
    let mut sheets = proc_macro2::TokenStream::new();
    let mut jobs = job::Jobs::default();
    let mut helds = held::Helds::default();
    let mut calls = Calls::default();
    let every = every::write(names, pages);
    for page in pages
        .iter()
        .filter(|p| p.reply.made.is_none() && p.place.every.is_none())
    {
        let mut layers = Vec::new();
        for id in &page.place.layers {
            let layer = pages
                .iter()
                .find(|p| p.reply.made.is_some() && p.name == *id)
                .ok_or_else(|| {
                    syn::Error::new(id.span(), "expected a method marked #[sark::layer]")
                })?;
            layers.push(layer);
        }
        if page.place.fallback || !page.place.paths.is_empty() {
            let captures = tree.add(page)?;
            let both = (&mut jobs, &mut helds);
            sheets.extend(names.sheet((&layers, page), &page.case, &captures, None, both)?);
        }
        if let Some(rpc) = calls.add(names, page, &layers)? {
            let case = quote::format_ident!("{}Rpc", page.case);
            let both = (&mut jobs, &mut helds);
            sheets.extend(names.sheet((&layers, page), &case, &[], Some(rpc), both)?);
        }
    }
    let visit = tree.write(names, &calls);
    let io = quote::quote!(#fiber::dope_manifold::io);
    let (decl, work, poll) = if jobs.cases.is_empty() {
        (quote::quote!(), quote::quote!(()), quote::quote!())
    } else {
        (
            jobs.write(names),
            quote::quote!((
                #fiber::dope_manifold::keep::Still<#job<'d>>,
                #server::Asks<'d>,
            )),
            quote::quote! {
                fn is_out(host: &mut Self::Host, work: &mut Self::Work) -> bool {
                    <#job as #fiber::page::Job>::is_out(host, work)
                }

                fn poll<C: #sark::reply::Carrier>(
                    host: &mut Self::Host, seat: #sark::Seat<'_, 'd, Self::Work>,
                    out: #sark::reply::Out<'_, C>,
                ) -> ::std::ops::ControlFlow<Option<#sark::Due>, #sark::reply::Sent> {
                    <#job as #fiber::page::Job>::goes(host, seat, out)
                }

                fn flow<'w, O: #io::Out<'w, #sark::reply::Owed>, P: #sark::reply::Plan>(
                    host: &mut Self::Host, work: &mut Self::Work,
                    io: &mut #io::Io<'w, 'd, O>, pen: #sark::reply::Pen<'_, P>,
                ) -> ::std::ops::ControlFlow<#sark::Pause, #sark::reply::Sent> {
                    <#job as #fiber::page::Job>::flow(host, work, io, pen)
                }
            },
        )
    };
    let [kept, whole] = helds.write(names);
    let checks = &calls.checks;
    let paths = tree.paths(names, &calls);
    Ok(quote::quote! {
        const _: () = {
        #checks
        #decl
        #kept
        #sheets
        #every
        impl<'d> #sark::App<'d> for #app {
            type Host = #fiber::Host<'d, Self>;
            type Work = (#work, <Self as #fiber::run::Server>::Access);
            type Around = #fiber::around::Layers<{ #server::AROUND }>;

            const ALT: bool = #server::ALT;

            #[allow(long_running_const_eval)]
            const PATHS: &'static #sark::head::Paths =
                &#sark::head::Paths::new(&[#(#paths),*]);

            #[inline(always)]
            fn route<V: #sark::Visit<'d, Self>>(
                verb: #sark::Verb, path: #sark::head::Found<'_>, __visit: V,
            ) -> V::Out {
                #visit
            }

            #whole

            #poll
        }
        };
    })
}
