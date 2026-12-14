use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        inputs::Body,
        serve::{
            Mode, duplex, flat,
            handle::{self, h1::plan::Wait, h1::route},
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
    let core = &paths.core;
    let fiber = &paths.fiber;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let retained = names.ident("__Retained");
    let [scope_lt, wire_lt] = names.lives(["__scope", "__wire"]);
    let [state, ctx, driver, this, date, input, head, buffer] = names.idents([
        "app_state",
        "ctx",
        "driver",
        "this",
        "date",
        "input",
        "head",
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
    let scratch = if plan.source.duplex.upgrade {
        quote!([&mut #date.2])
    } else if enabled {
        quote!([&mut #buffer])
    } else {
        quote!([])
    };
    let storage = (enabled && !plan.source.duplex.upgrade)
        .then(|| quote!(let mut #buffer = ::std::vec::Vec::new();));
    let recv_fn = if enabled {
        quote! {
            fn retention(&self) -> #receive::limits::Budget { self.#f_stamp.1 }
            fn receive<#scope_lt, #retained: #core::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                #ctx: #native,
                #input: ::core::option::Option<#scoped::Head<#scope_lt, #wire_lt, 'd, #wire, #identity::Path>>,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lt>>
            where #wire_lt: #scope_lt {
                let #this = self.project();
                let #date = #this.#f_stamp;
                let Some(#head) = #input else {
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
            fn receive<#scope_lt, #retained: #core::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                mut #ctx: #native, #input: #retained,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #receive::Outcome
            where #wire_lt: #scope_lt {
                let #this = self.project();
                let #date = #this.#f_stamp;
                #state.receive(#worker, &mut #ctx, #input.as_ref(), #driver)
            }
        }
    };
    let h2c = plan.cleartext.map(|h2| {
        let prefix = names.ident("prefix");
        let initial = plan.connection(paths, quote!(#prefix));
        quote! {
            impl<#wire_lt, #defs> #h2::server::runtime::app::Http1<
                #wire_lt, 'd, #identity,
            > for #app_ty
            where #bounds 'd: #wire_lt,
                #state_ty: #h1::server::listener::failure::Policy<#wire>,
            {
                type TransportTag = #tag;
                fn prefixed(#prefix: #core::http::preface::Prefix) -> Self::Conn { #initial }
                fn receive_head<#scope_lt>(
                    self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                    #ctx: #native,
                    #head: #scoped::Head<#scope_lt, #wire_lt, 'd, #wire, #identity::Path>,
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
    let selected = names.ident("__selected_input");
    let [r_state, running, head, bytes, ingress] =
        names.idents(["state_value", "active_value", "head", "bytes", "ingress"]);
    let mut arms = Vec::new();
    for (_, item, row) in plan.heads() {
        if item.entry.mode.is_upgrade() {
            continue;
        }
        let task = match &item.mode {
            Mode::Fiber { fiber, .. } => Some(fiber.body),
            _ => None,
        };
        let codec = &row.codec;
        let buffer = quote!(<#codec as #core::body::flow::Codec<'d>>::Buffer);
        let audit = quote!(#core::body::flow::Ingress::<'d, #buffer>);
        let retained = quote!(#audit::retained_len(#ingress));
        let parts = quote!(#audit::audit_chunks(#ingress));
        let total = if task.is_some() {
            quote!((1, #retained, #parts))
        } else {
            let request = &item.schema;
            let project = route::projection(paths, request, false);
            quote!({
                let #head = &#selected.head.head;
                let #bytes = <#project as #core::request::Projection<#request>>::retained(#head);
                (1, #bytes + #retained, usize::from(#bytes != 0) + #parts)
            })
        };
        for wait in row.waits.into_iter().flatten() {
            if matches!(wait, Wait::Finish(_)) || matches!(task, Some(Body::Discarded)) {
                arms.push(quote!((1, 0, 0)));
            } else {
                arms.push(quote! {
                    let #selected = #selected.get();
                    let #ingress = &#selected.body.0;
                    #total
                });
            }
        }
    }
    let input = if arms.is_empty() {
        quote!((0, 0, 0))
    } else {
        let dispatch = flat::dispatch(&quote!(#core::o3::base::Either), &selected, &arms);
        quote! {
            match #r_state.0.read() {
                ::core::option::Option::None => (0, 0, 0),
                ::core::option::Option::Some(#selected) => { #dispatch }
            }
        }
    };
    let active = if context.exec.queued.is_empty() {
        quote!((0, 0))
    } else if context.plan.tasks.bodies {
        quote!(#running.audit())
    } else {
        let h1 = &paths.h1;
        quote!((usize::from(<Self::Activity as #h1::session::output::Activity>::is_active(#running)), 0))
    };
    quote! {
        fn audit_input(#r_state: &Self::Request) -> (usize, usize, usize) {
            #input
        }
        fn audit_active(#running: &Self::Activity) -> (usize, usize) {
            #active
        }
    }
}
