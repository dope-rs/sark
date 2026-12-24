use crate::routes::{self, rpc};

mod asks;
mod body;
mod read;

/// when an argument is read, and when it is judged
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum When {
    Now,
    /// read at the call, judged behind the layers
    Held,
    /// read when the page runs
    Late,
}

#[derive(Default)]
pub(super) struct Code {
    pub(super) marks: proc_macro2::TokenStream,
    pub(super) early: proc_macro2::TokenStream,
    pub(super) late: proc_macro2::TokenStream,
    pub(super) types: proc_macro2::TokenStream,
    pub(super) values: proc_macro2::TokenStream,
    /// the types that are read when the page runs
    pub(super) held: proc_macro2::TokenStream,
    pub(super) own: Option<proc_macro2::TokenStream>,
}

#[derive(Default)]
pub(super) struct Facts {
    pub(super) keeps: bool,
    pub(super) peer: bool,
    pub(super) errors: bool,
    pub(super) refuses: bool,
    pub(super) guarded: bool,
}

/// a page behind its layers, as the code that calls it
pub(super) struct Plan<'a> {
    id: &'a syn::Ident,
    log: &'a proc_macro2::TokenStream,
    pub(super) route: &'a proc_macro2::TokenStream,
    pub(super) rpc: Option<rpc::Rpc>,
    pub(super) asks: asks::Asks,
    pub(super) body: body::Body,
    pub(super) code: Code,
    pub(super) facts: Facts,
}

impl<'a> Plan<'a> {
    pub(super) fn new(
        log: &'a proc_macro2::TokenStream,
        id: &'a syn::Ident,
        route: &'a proc_macro2::TokenStream,
        most: &proc_macro2::TokenStream,
        rpc: Option<rpc::Rpc>,
    ) -> Self {
        Self {
            id,
            log,
            route,
            rpc,
            asks: asks::Asks::default(),
            body: body::Body::new(most),
            code: Code::default(),
            facts: Facts::default(),
        }
    }

    pub(super) fn build(
        &mut self,
        names: &routes::Names,
        (layers, page): (&[&routes::Page], &routes::Page),
        captures: &[String],
        waits: bool,
    ) -> syn::Result<proc_macro2::TokenStream> {
        self.facts.errors = waits
            && (!layers.is_empty()
                || self.rpc.as_ref().is_some_and(|rpc| rpc.item.is_some())
                || page.args.iter().any(|a| {
                    a.borrows && a.attrs.iter().any(|attr| attr.path().is_ident("status"))
                }));
        self.facts.guarded = waits && !layers.is_empty() && self.rpc.is_none();
        let mut steps = proc_macro2::TokenStream::new();
        for (i, layer) in layers.iter().enumerate() {
            let sark = &names.sark;
            let invoke = self.invoke(names, (&layers[..i], layer), captures, waits, &mut steps)?;
            let value = quote::format_ident!("__layer{i}");
            let error = quote::quote!(#sark::Error::from(error));
            let fail = if waits {
                let error = self.error(&error);
                quote::quote!(return Err(#error))
            } else {
                self.fail(sark, &error)
            };
            steps.extend(quote::quote! {
                let #value = match #invoke {
                    Ok(value) => value,
                    Err(error) => #fail,
                };
            });
        }
        self.body.begin();
        let run = self.invoke(names, (layers, page), captures, waits, &mut steps)?;
        if waits {
            self.code.late = steps;
        } else {
            self.code.early = steps;
        }
        Ok(run)
    }

    fn invoke(
        &mut self,
        names: &routes::Names,
        (layers, page): (&[&routes::Page], &routes::Page),
        captures: &[String],
        waits: bool,
        steps: &mut proc_macro2::TokenStream,
    ) -> syn::Result<proc_macro2::TokenStream> {
        let routes::Names { sark, app, .. } = names;
        let i = layers.len();
        let is_layer = page.reply.made.is_some();
        let is_held = self.facts.guarded && !is_layer;
        let mut late = proc_macro2::TokenStream::new();
        let name = &page.name;
        let mut args = proc_macro2::TokenStream::new();
        for (j, arg) in page.args.iter().enumerate() {
            use crate::routes::Source;
            let ty = &arg.ty;
            let key = arg.name.to_string();
            let path = captures.contains(&key);
            if !path && let Some(at) = arg.maker(layers) {
                let value = quote::format_ident!("__layer{at}");
                args.extend(quote::quote!(#value,));
                continue;
            }
            let var = quote::format_ident!("__v{i}_{j}");
            args.extend(quote::quote!(#var,));
            let when = match arg.source(path) {
                _ if !waits => When::Now,
                _ if arg.borrows => When::Late,
                Source::Plain if is_held => When::Held,
                Source::Whole if is_held => When::Late,
                _ => When::Now,
            };
            self.facts.keeps |= when == When::Late;
            self.facts.refuses |= when != When::Now;
            let slot = quote::format_ident!("__s{i}_{j}");
            let mut ty = quote::quote!(#ty);
            let read = match self.message(sark, arg, is_layer, &var) {
                Some([own, read, finish]) => {
                    ty = own;
                    steps.extend(finish);
                    read
                }
                None => {
                    use crate::routes::plan::read::Read;
                    let read = Read {
                        arg,
                        key: &key,
                        is_path: path,
                        when,
                        slot: &slot,
                    };
                    read.write(self, sark)?
                }
            };
            if when == When::Held {
                late.extend(quote::quote! {
                    let #var: #ty = match #var {
                        Ok(value) => value,
                        Err(refusal) => return Ok(Err(refusal)),
                    };
                });
                ty = quote::quote!(::std::result::Result<#ty, #sark::Refusal>);
            }
            let bind = quote::quote!(let #var: #ty = #read;);
            if waits && when != When::Late {
                self.code.types.extend(quote::quote!(#ty,));
                self.code.values.extend(quote::quote!(#var,));
                self.code.early.extend(bind);
            } else {
                self.code.held.extend(quote::quote!(#ty,));
                late.extend(bind);
            }
        }
        if is_held && self.facts.keeps {
            steps.extend(self.body.gather(names, self.facts.guarded));
        }
        steps.extend(late);
        let target = if page.kind.method {
            quote::quote!(__app.#name)
        } else {
            quote::quote!(#app::#name)
        };
        let invoke = if page.kind.fixed {
            target
        } else if page.kind.waits {
            let own = quote::quote!(#target(#args fiber));
            self.code.own = Some(own.clone());
            quote::quote!(#own.await)
        } else {
            quote::quote!(#target(#args))
        };
        Ok(invoke)
    }

    fn message(
        &mut self,
        sark: &proc_macro2::TokenStream,
        arg: &routes::Arg,
        is_layer: bool,
        var: &syn::Ident,
    ) -> Option<[proc_macro2::TokenStream; 3]> {
        use crate::routes::rpc::inner;
        let ty = &arg.ty;
        let rpc = self.rpc.as_ref()?;
        if is_layer || !arg.attrs.is_empty() || inner(ty, "Sender").is_some() {
            return None;
        }
        let grpc = &rpc.grpc;
        let Self { log, route, .. } = self;
        let method = &rpc.method;
        let mut own = quote::quote!(#ty);
        let mut take = quote::quote!((#method).take);
        let mut finish = None;
        if rpc.item.is_some() && inner(ty, "Streaming").is_none() {
            own = quote::quote!(#grpc::Streaming<#ty>);
            take = quote::quote!(<#own as #grpc::Input>::take);
            finish = Some(quote::quote! {
                let #var = match #var.unary(fiber).await {
                    Ok(value) => value,
                    Err(error) => return Err(error),
                };
            });
        }
        self.body.flow(quote::quote!(<#own as #grpc::Input>::FLOWS));
        let read = quote::quote! {
            match #take(__call, __req) {
                Ok(value) => value,
                Err(error) => {
                    let sent = #sark::Response::send(error, __out);
                    return ::std::ops::ControlFlow::Continue(sent.told::<#log>(#route));
                }
            }
        };
        Some([own, read, finish.unwrap_or_default()])
    }

    pub(super) fn error(&self, error: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
        match &self.rpc {
            Some(rpc) => {
                let grpc = &rpc.grpc;
                quote::quote!(#grpc::Status::from(#error))
            }
            None => error.clone(),
        }
    }

    fn fail(
        &self,
        sark: &proc_macro2::TokenStream,
        error: &proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        let Self { log, route, .. } = self;
        let error = self.error(error);
        quote::quote!(return ::std::ops::ControlFlow::Continue(
            #sark::Response::send(#error, __out).told::<#log>(#route)
        ))
    }
}
