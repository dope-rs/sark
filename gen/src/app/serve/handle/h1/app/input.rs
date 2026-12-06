use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{
        duplex,
        handle::{
            self,
            h1::{plan, route},
            task::body::{Phase, Stage},
        },
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) fn receive(
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
    defs: &TokenStream,
    app_ty: &TokenStream,
    bounds: &TokenStream,
    native: &TokenStream,
    tag: &TokenStream,
) -> (TokenStream, TokenStream) {
    let paths = context.paths;
    let names = &context.plan.spec.state_generics;
    let state_ty = context.plan.spec.state.ty();
    let h1 = &paths.h1;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let retained = names.ident("__Retained");
    let [scope_lt, wire_lt] = names.lives(["__scope", "__wire"]);
    let [
        state,
        ctx,
        driver,
        this,
        date,
        input,
        head,
        bytes,
        tail,
        flow,
        buffer,
    ] = names.locals([
        "app_state",
        "ctx",
        "driver",
        "this",
        "date",
        "input",
        "head",
        "__bytes",
        "__tail",
        "__flow",
        "__scratch",
    ]);
    let [f_core, f_life, f_stamp] = ["core", "lifecycle", "stamp"].map(local);
    let enabled = matches!(plan.source.duplex.state(), duplex::State::Enabled);
    let receive = quote!(#fiber::dope::manifold::app::receive);
    let scoped = quote!(#fiber::dope::manifold::network::wire::receive::scoped);
    let clockref = if enabled {
        quote!(&#date.0)
    } else {
        quote!(&*#date)
    };
    let worker = quote!(&mut #h1::session::Worker { app: #this.#f_core, life: #this.#f_life, clock: #clockref });
    let scratch = if plan.upgrade {
        quote!([&mut #date.2])
    } else if enabled {
        quote!([&mut #buffer])
    } else {
        quote!([])
    };
    let storage =
        (enabled && !plan.upgrade).then(|| quote!(let mut #buffer = ::std::vec::Vec::new();));
    let recv_fn = if enabled {
        quote! {
            fn retention(&self) -> #receive::limits::Budget { self.#f_stamp.1 }
            fn receive<#scope_lt, #retained: #http::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                #ctx: #native,
                #input: #scoped::Input<#scope_lt, #wire_lt, 'd, #wire>,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lt>>
            where #wire_lt: #scope_lt {
                let #this = self.project();
                let #date = #this.#f_stamp;
                let Some(#head) = #input.head() else {
                    return Ok(#receive::Outcome::Continue);
                };
                #storage
                #state.receive_head(
                    #worker, #ctx, #head, #driver, #scratch,
                )
            }
        }
    } else {
        quote! {
            fn receive<#scope_lt, #retained: #http::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                mut #ctx: #native, #input: #retained,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #receive::Outcome
            where #wire_lt: #scope_lt {
                let #this = self.project();
                let #date = #this.#f_stamp;
                let #bytes = #input.as_ref();
                let mut #tail = #h1::pump::Tail::Empty;
                let #flow = #state.receive(
                    #worker, &mut #ctx, #bytes,
                    #driver, &mut #tail,
                );
                match (#flow, #tail) {
                    (#h1::session::Flow::Closed, _) => #receive::Outcome::CloseAfter,
                    (_, #h1::pump::Tail::Empty) => #receive::Outcome::Continue,
                    (_, #h1::pump::Tail::Handoff { staged, .. }) => match staged {},
                }
            }
        }
    };
    let h2c = plan.cleartext.map(|h2| {
        let prefix = names.local("prefix");
        let request = &plan.state.name;
        let initial = plan.connection(
            paths,
            quote! {
                if #prefix.as_ref().is_empty() {
                    #request::Empty
                } else {
                    #request::Prefix { prefix: #prefix }
                }
            },
        );
        quote! {
            impl<#wire_lt, #defs> #h2::server::runtime::app::Http1<
                #wire_lt, 'd, #identity,
            > for #app_ty
            where #bounds 'd: #wire_lt,
                #state_ty: #h1::server::listener::failure::Policy<#wire>,
            {
                type TransportTag = #tag;
                fn prefixed(#prefix: #http::preface::Prefix) -> Self::Conn { #initial }
                fn receive_head<#scope_lt>(
                    self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                    #ctx: #native,
                    #head: #scoped::Head<#scope_lt, #wire_lt, 'd, #wire>,
                    #driver: &mut #fiber::dope::core::driver::Local<'d>,
                ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lt>> {
                    let #this = self.project();
                    let #date = #this.#f_stamp;
                    #storage
                    #state.receive_head(
                        #worker, #ctx, #head, #driver, #scratch,
                    )
                }
            }
        }
    });
    (recv_fn, quote!(#h2c))
}

pub(super) fn audit(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let state_ty = context.plan.spec.state.ty();
    let env = names.lifetime("env");
    let state = &plan.state.name;
    let [
        r_state,
        running,
        header,
        head,
        source,
        prefix,
        bytes,
        chunks,
        ingress,
        pending,
    ] = names.locals([
        "state_value",
        "active_value",
        "header",
        "head",
        "source",
        "prefix",
        "bytes",
        "chunks",
        "ingress",
        "pending",
    ]);
    let heads = plan.heads().map(|(index, item)| {
        let variant = plan::State::head(index);
        let request = item.entry.schema(paths, state_ty, &env);
        let line = route::line_type(paths, &request, item.entry);
        let project = route::projection(paths, &request, item.entry.mode.is_upgrade());
        quote! {
            #state::#variant { header: #header } => {
                let (#bytes, #chunks) = <#project as
                    #h1::wire::raw::Storage<#request, #line>>::retained(
                        &#header.source, &#header.token,
                    );
                (1, #bytes, #chunks)
            }
        }
    });
    let bodies = plan
        .heads()
        .filter(|entry| !entry.1.entry.mode.is_upgrade())
        .flat_map(|(index, item)| {
            Stage::h1(&item.mode, item.is_bodyless())
                .map(|(phase, stage, _limit)| {
                    let variant = quote::format_ident!("{phase}{index:04}");
                    let empty = matches!(stage, Stage::Receiving(Phase::Finished) | Stage::BufferedFinish) || matches!(&item.mode,
                        crate::app::serve::Mode::Fiber { fiber, .. }
                            if matches!(fiber.body, crate::app::inputs::Body::Discarded));
                    let field = (!empty).then(|| quote!(ingress: #ingress,));
                    let schema = item.entry.schema(paths, state_ty, &env);
                    let codec = if matches!(item.mode, crate::app::serve::Mode::Fiber { .. }) {
                        quote!(<#schema as #core::route::Own<'d>>::Codec)
                    } else {
                        quote!(<#schema as #core::route::Schema>::Body)
                    };
                    let buffer = quote!(<#codec as #core::body::flow::raw::Codec<'d>>::Buffer);
                    let ing_ty = quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Ingress);
                    let retained = if empty {
                        quote!(0)
                    } else {
                        quote!(<#ing_ty as #core::body::flow::raw::Ingress<'d, #buffer>>::retained_len(#ingress))
                    };
                    let parts = if empty {
                        quote!(0)
                    } else {
                        quote!(<#ing_ty as #core::body::flow::raw::Ingress<'d, #buffer>>::audit_chunks(#ingress))
                    };
                    if matches!(item.mode, crate::app::serve::Mode::Fiber { .. }) {
                        quote!(#state::#variant { #field .. } => (1, #retained, #parts))
                    } else {
                        let request = item.entry.schema(paths, state_ty, &env);
                        let project = quote!(<#request as #core::route::Schema>::Head);
                        quote! {
                            #state::#variant { request: #core::decode::raw::Buffered { head: #head, .. }, #field .. } => {
                                let #bytes = <#project as
                                    #core::request::Projection<#request>>::retained(#head);
                                (1, #bytes + #retained, usize::from(#bytes != 0) + #parts)
                            }
                        }
                    }
                })
                .collect::<Vec<_>>()
        });
    let prefixes = plan.cleartext.is_some().then(|| {
        quote! {
            #state::Prefix { prefix: #prefix } => (1, #prefix.as_ref().len(), 1),
        }
    });
    let active = if !plan.has_tasks() {
        quote!((0, 0))
    } else if plan.streaming {
        let active = &plan.state.active;
        quote! {
            match #running {
                #active::Idle => (0, 0),
                #active::Task { .. } => (1, 0),
                #active::Pending { value: #pending, .. } => (
                    1,
                    #fiber::dope::core::io::transfer::Len::from_nonzero(
                        #pending.0.geometry().wire(),
                    ).into_raw(),
                ),
            }
        }
    } else {
        quote!((usize::from(#running.is_some()), 0))
    };
    quote! {
        fn audit_input(#r_state: &Self::Request) -> (usize, usize, usize) {
            match #r_state {
                #state::Empty => (0, 0, 0),
                #state::Line { source: #source } => (1, #core::o3::buffer::write::consume::Consume::remaining(#source), 1),
                #state::Unrouted { header: #header } => {
                    let #bytes = #header.token.as_ref().len();
                    (1, #bytes, usize::from(#bytes != 0))
                }
                #prefixes
                #(#heads,)*
                #(#bodies,)*
            }
        }
        fn audit_active(#running: &Self::Activity) -> (usize, usize) {
            #active
        }
    }
}
