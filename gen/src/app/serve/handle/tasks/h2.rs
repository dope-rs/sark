use crate::{
    app::{
        route,
        serve::{
            self, flat,
            handle::{self, task::h2::lanes, tasks::Call},
        },
    },
    runtime::paths::Path,
};
use proc_macro2::TokenStream;
use quote::quote;

fn terminal(
    h2: &Path,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
) -> TokenStream {
    let paths = context.paths;
    let core = &paths.core;
    let route = task.route();
    let state = context.plan.spec.state.ty();
    let method = task.route.entry.method.response(paths);
    let end = if task.route.entry.method == route::Method::Head {
        quote!(())
    } else {
        let body = flat::case(&queued.name, &task.phase("Body"));
        quote!(#core::manifold::task::Body<
            #body, <#route as #core::manifold::Route<#state>>::Stream<'d>,
        >)
    };
    quote!(<#end as #h2::server::task::response::Terminal<
        'd, #route, _, Self, { #method as ::core::primitive::u8 },
    >>)
}

pub(in crate::app::serve::handle) fn emit(
    h2: &Path,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    request: &TokenStream,
    contract: &TokenStream,
) -> TokenStream {
    let paths = context.paths;
    let key_ty = paths.h2_key();
    let lanes = lanes(h2);
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let id = names.ident("__ID");
    let brand = names.lifetime("brand");
    let flat = &queued.ty;
    let count = context.plan.quotas.len();
    let carrier = names.ident("__connection");
    let [origin, lane] = names.idents(["__Origin", "__X"]);
    let [plane, call, turn, row, slot, reg] =
        names.lives(["__plane", "__call", "__turn", "__row", "__slot", "__reg"]);
    let [state, driver, batch, quotas, native, entry] = names.idents([
        "__selected",
        "__driver",
        "__batch",
        "__quotas",
        "__turn",
        "__entry",
    ]);
    let [item, outcome, requeue, arm, done] =
        names.idents(["__item", "__outcome", "__requeue", "__arm", "__completed"]);
    let task_ns = quote!(#fiber::dope_fiber::task);
    let schedule = quote!(#task_ns::storage::fixed::schedule::entry);
    let target = quote!(#h2::server::Target<'d, #id>);
    let conn = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #id>);
    let task_id = quote!(#task_ns::storage::fixed::Id<#brand, 'd, #id, #core::o3::depot::arena::slab::external::Key<#core::o3::base::num::Epoch>>);
    let [reg_task, incoming] = names.idents(["__task", "__incoming"]);
    let mut heads = Vec::new();
    let mut calls = Vec::new();
    let other = quote!(::core::unreachable!("head"));
    for task in context.exec.queued() {
        let (n, quota) = flat::quota(task.quota(), quote!(#quotas));
        if task.is_stream() {
            let terminal = terminal(h2, context, queued, task);
            let head = flat::case(&queued.name, &task.phase("Head"));
            calls.push(Call::Future(quote! {
                #terminal::poll_stream::<_, #request, _, _, #head, #n>(
                    #batch, #state, #outcome, #requeue, #head::Value, #quota,
                )
            }));
            calls.push(Call::Head(quote! {
                <Self as #contract>::poll_head(#batch, #state, #requeue)
            }));
            heads.resize(calls.len() - 1, other.clone());
            heads.push(quote! {
                let #done = #arm.take();
                #terminal::complete(
                    #native, #carrier, #entry.vacate(), #done, #reg_task, #incoming, #quota,
                )
            });
        } else if matches!(task.route.mode, serve::Mode::Fiber { .. }) {
            let route = task.route();
            let case = flat::case(&queued.name, &task.phase("Future"));
            calls.push(Call::Future(quote! {
                <Self as #contract>::poll_fixed::<_, _, #route, _, _, #n>(
                    #batch, #state, #outcome, #requeue, #quota, #case::Value,
                )
            }));
        }
        if task.route.is_streaming() {
            calls.push(Call::Body(quote! {
                <Self as #contract>::poll_body::<_, _, _, #n>(
                    #batch, #state, #outcome, #requeue, #quota,
                )
            }));
        }
    }
    let consume = if heads.is_empty() {
        other
    } else {
        heads.resize(calls.len(), other);
        let select = flat::select(paths, &queued.name, quote!(#entry.value()), &arm, &heads);
        quote! {
            let mut #entry = #entry;
            #select
        }
    };
    let poll = super::poll(context, queued, calls);
    quote! {
        fn poll<#plane, #call, #turn, #origin: #core::body::credit::Origin, #lane>(
            #item: #schedule::Item<#plane, #turn, 'd, #flat, #target>,
            #driver: &#call mut #fiber::dope::core::driver::Local<'d>,
            #quotas: &mut [u32; #count],
            #batch: &mut #h2::server::task::run::Batch<
                '_, '_, '_, '_, 'd, #request, #origin, #lane, #task_id,
            >,
        ) -> (#fiber::dope::core::driver::schedule::app::step::Flow,
            #core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>)
        where
            'd: #call,
            #turn: #call,
            #lane: #h2::server::lane::Plan<'d, Conn = #conn>,
        {
            #poll
        }

        fn consume_head<#slot, #reg, #row, #origin: #core::body::credit::Origin, #lane>(
            #entry: #schedule::Record<#slot, 'd, #flat, #target>,
            #reg_task: #h2::server::task::registry::Entry<#reg, #task_id>,
            #incoming: #core::o3::depot::queue::indexed::lanes::entry::raw::Slot<
                #row, #key_ty,
                #request, #lanes,
                #core::o3::depot::map::keyed::exact::phase::Occupied,
            >,
            #quotas: &mut [u32; #count],
            #carrier: &mut #h2::conn::machine::Connection<
                'd, #http::field::metadata::block::Plan, #lane::Fields,
                #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
            >,
            #native: &mut #h2::server::task::run::Turn<'_, '_, 'd, #lane>,
        ) -> #core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
        where
            'd: #row,
            #lane: #h2::server::lane::Plan<'d, Conn = #conn>,
        {
            #consume
        }
    }
}
