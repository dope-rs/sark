use proc_macro2::TokenStream;
use crate::{
    app::{
        route,
        serve::{self, flat, handle},
    },
    runtime::paths::{Path, Paths},
};

fn fixed(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
    contract: &TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let carrier = names.local("__connection");
    let account = names.local("__account");
    let project = quote::format_ident!("{}Projection", queued.name);
    let phase = quote::format_ident!("{}H2IncomingPhase", spec.name);
    let done = quote::format_ident!("{}Fixed", task.route.prepared);
    let variant = task.phase("Future");
    let case = flat::case(&queued.name, &variant);
    let route = task.route();
    let [
        selected,
        cx,
        permit,
        quotas,
        requests,
        registry,
        index,
        limits,
        native,
        publish,
    ] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__requests",
        "__registry",
        "__index",
        "__limits",
        "__turn",
        "__published",
    ]);
    let (count, quota) = flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    quote! {
        #project::#variant { .. } => {
            let #selected = #core::o3::mem::Lease::open(
                unsafe { #selected.into_parts().0.project::<#case>() }, (),
            );
            unsafe {
                <Self as #contract>::poll_fixed::<_, _, _, #route, _, #case, _, #count>(
                    #native, #selected, #cx, #permit, #quota,
                    #phase::#done, #publish,
                    #requests, #account, #registry, #index, #carrier, #limits,
                )
            }
        },
    }
}

fn stream(
    paths: &Paths,
    h2: &Path,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
    request: &TokenStream,
    contract: &TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let carrier = names.local("__connection");
    let account = names.local("__account");
    let project = quote::format_ident!("{}Projection", queued.name);
    let future_v = task.phase("Future");
    let head_v = task.phase("Head");
    let future_c = flat::case(&queued.name, &future_v);
    let head_c = flat::case(&queued.name, &head_v);
    let phase = quote::format_ident!("{}H2IncomingPhase", context.plan.spec.name);
    let route = task.route();
    let state = context.plan.spec.state.ty();
    let end = if task.route.entry.method == route::Method::Head {
        quote!(())
    } else {
        let body = flat::case(&queued.name, &task.phase("Body"));
        quote!(#core::manifold::task::Body<
            #body, <#route as #core::manifold::Route<#state>>::Stream<'d>,
        >)
    };
    let [
        selected,
        cx,
        permit,
        quotas,
        requests,
        registry,
        index,
        limits,
        native,
        publish,
    ] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__requests",
        "__registry",
        "__index",
        "__limits",
        "__turn",
        "__published",
    ]);
    let (count, quota) = flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    quote! {
        #project::#future_v { .. } => {
            let #selected = #core::o3::mem::Lease::open(
                unsafe { #selected.into_parts().0.project::<#future_c>() }, (),
            );
            unsafe {
                <#end as #h2::server::task::response::raw::Terminal<'d, #route, _, Self>>::poll_stream::<
                    _, #request, _, _, _, _, #future_c, #head_c, _, #count,
                >(
                    #native, #selected, #cx, #permit, #head_c::Value,
                    #phase::Task, #quota, #publish,
                    #requests, #account, #registry, #index, #carrier, #limits,
                )
            }
        },
        #project::#head_v { .. } =>
            <Self as #contract>::poll_head(#native, #selected, #cx, #permit, #index),
    }
}

fn body(
    paths: &Paths,
    h2: &Path,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
    request: &TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let id = names.ident("__ID");
    let core = &paths.core;
    let carrier = names.local("__connection");
    let account = names.local("__account");
    let project = quote::format_ident!("{}Projection", queued.name);
    let variant = task.phase("Body");
    let case = flat::case(&queued.name, &variant);
    let route = task.route();
    let state = context.plan.spec.state.ty();
    let actual = quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>);
    let phase = quote::format_ident!("{}H2IncomingPhase", context.plan.spec.name);
    let [
        selected,
        cx,
        permit,
        quotas,
        requests,
        registry,
        index,
        limits,
        native,
        publish,
    ] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__requests",
        "__registry",
        "__index",
        "__limits",
        "__turn",
        "__published",
    ]);
    let (count, quota) = flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    quote! {
        #project::#variant { .. } => {
            let #selected = #core::o3::mem::Lease::open(
                unsafe { #selected.into_parts().0.project::<#case>() }, (),
            );
            unsafe {
                <Self as #h2::server::task::raw::BodyResume<'d, #id>>::poll_body::<#request, _, _, _, #actual, #case, _, #count>(
                    #native, #selected, #cx, #permit, #quota,
                    #phase::Body, #phase::End, #publish,
                    #requests, #account, #registry, #index, #carrier, #limits,
                )
            }
        },
    }
}

pub(in crate::app::serve::handle) fn emit(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    request: &proc_macro2::TokenStream,
    contract: &TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let Some(h2) = paths.h2() else {
        return proc_macro2::TokenStream::new();
    };
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let id = names.ident("__ID");
    let brand = names.lifetime("brand");
    let flat = &queued.ty;
    let account = names.local("__account");
    let count = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let carrier = names.local("__connection");
    let [mode, report, fields] = names.idents(["__M", "__P", "__F"]);
    let [plane, call, turn, row, slot, reg] =
        names.lives(["__plane", "__call", "__turn", "__row", "__slot", "__reg"]);
    let [
        selected,
        cx,
        permit,
        quotas,
        requests,
        registry,
        index,
        limits,
        native,
        publish,
        value,
        entry,
    ] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__requests",
        "__registry",
        "__index",
        "__limits",
        "__turn",
        "__published",
        "__value",
        "__entry",
    ]);
    let task_ns = quote!(#fiber::dope::core::executor::task);
    let schedule = quote!(#task_ns::storage::fixed::schedule);
    let target = quote!(#h2::server::Target<'d, #id>);
    let conn = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #id>);
    let task_id = quote!(#task_ns::storage::fixed::Id<#brand, 'd, #id, #core::o3::depot::arena::slab::external::Key<#core::o3::base::num::Epoch>>);
    let done_t = if context.exec.fibers().iter().any(|(_, kind)| kind.stream) {
        let name = flat::completed(&queued.name);
        quote!(#name)
    } else {
        quote!(::core::convert::Infallible)
    };
    let [done_p, reg_task, incoming] = names.locals(["__completed_phase", "__task", "__incoming"]);
    let mut consume = proc_macro2::TokenStream::new();
    let mut arms = proc_macro2::TokenStream::new();
    for task in context.exec.queued() {
        let kind = match &task.route.mode {
            serve::Mode::Fiber { fiber, .. } => Some(fiber),
            _ => None,
        };
        if let Some(kind) = kind {
            if kind.stream {
                arms.extend(stream(paths, h2, context, queued, task, request, contract));
            } else {
                arms.extend(fixed(paths, context, queued, task, contract));
            }
        }
        if task.route.entry.method != route::Method::Head
            && (task.is_stream()
                || matches!(task.route.mode, crate::app::serve::Mode::Stream { .. }))
        {
            arms.extend(body(paths, h2, context, queued, task, request));
        }
        if kind.is_some_and(|kind| kind.stream) {
            let head_v = task.phase("Head");
            let head_c = flat::case(&queued.name, &head_v);
            let route = task.route();
            let state = context.plan.spec.state.ty();
            let end = if task.route.entry.method == route::Method::Head {
                quote!(())
            } else {
                let body = flat::case(&queued.name, &task.phase("Body"));
                quote!(#core::manifold::task::Body<
                    #body, <#route as #core::manifold::Route<#state>>::Stream<'d>,
                >)
            };
            let quota = flat::quota(context.exec.queued_quota(task), quote!(#quotas)).1;
            let req_id = names.local("__completed_id");
            let done = names.local("__completed");
            let vacant = names.local("__completed_vacant");
            consume.extend(quote! {
                #done_t::#head_v => unsafe {
                    let (#core::manifold::task::Head {
                        completed: #done, id: #req_id, ..
                    }, #vacant) = #entry.project::<#head_c>().take();
                    <#end as #h2::server::task::response::raw::Terminal<
                        'd, #route, _, #flat,
                    >>::complete(
                        #native, #carrier, #vacant, #req_id, #done,
                        #reg_task, #incoming, #quota,
                    )
                },
            });
        }
    }
    quote! {
        fn poll<#plane, #call, #turn, #mode, #report, #fields>(
            mut #selected: #core::o3::mem::Lease<
                #schedule::raw::Record<#plane, 'd, #flat, #target, #schedule::ready::owned::Dequeued<#plane, 'd, #target>>,
                #core::o3::mem::lease::Open,
            >,
            #cx: #task_ns::context::Context<#call, 'd>,
            #permit: #fiber::dope::core::driver::schedule::app::Permit<#turn, 'd>,
            #quotas: &mut [u32; #count],
            #requests: &mut #core::manifold::schedule::Runtime<#h2::stream::Key, #request, #h2::conn::DataBlock, 9>,
            #account: &mut #core::body::credit::raw::Account,
            #registry: &mut #h2::server::task::registry::Table,
            #index: &mut #core::o3::depot::map::direct::Table<#h2::stream::Key, #task_id>,
            #limits: &#h2::server::Config,
            #carrier: &mut #h2::conn::machine::Connection<
                'd, #h2::ServerRole, #fields,
                #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
            >,
            #native: &mut #h2::server::task::raw::Turn<'_, '_, 'd, #conn, #mode, #report>,
            #publish: &mut bool,
        ) -> (#fiber::dope::core::driver::schedule::app::step::Flow,
            #core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>)
        where
            'd: #call,
            #turn: #call,
            #mode: #core::life::Mode<#conn, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
            #report: #h2::server::app::Response<#core::life::exchange::Id<#conn, #h2::stream::Key>>,
            #fields: #http::field::metadata::section::rules::Policy,
        {
            let #value = #selected.parts_mut().0.value();
            match #value.project() { #arms }
        }

        unsafe fn consume_head<#slot, #reg, #row, #mode, #report, #fields>(
            mut #entry: #schedule::raw::Record<#slot, 'd, #flat, #target, #schedule::raw::Attached<#slot, 'd, #target>>,
            #reg_task: #h2::server::task::registry::Entry<#reg, #task_id>,
            #incoming: #core::o3::depot::queue::indexed::lanes::entry::raw::Slot<
                #row, #h2::stream::Key,
                #request, 9, true,
            >,
            #quotas: &mut [u32; #count],
            #carrier: &mut #h2::conn::machine::Connection<
                'd, #h2::ServerRole, #fields,
                #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
            >,
            #native: &mut #h2::server::task::raw::Turn<'_, '_, 'd, #conn, #mode, #report>,
        ) -> #core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
        where
            'd: #row,
            #mode: #core::life::Mode<#conn, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
            #report: #h2::server::app::Response<#core::life::exchange::Id<#conn, #h2::stream::Key>>,
            #fields: #http::field::metadata::section::rules::Policy,
        {
            let #done_p = {
                let #value = #entry.value();
                ::core::ptr::NonNull::from(unsafe { #value.get_unchecked_mut() })
                    .cast::<#done_t>()
            };
            match *unsafe { #done_p.as_ref() } { #consume }
        }
    }
}
