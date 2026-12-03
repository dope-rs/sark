use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        route,
        serve::{self, flat, handle},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) struct Tasks {
    pub(super) h3_drive_body: TokenStream,
    pub(super) h3_selected: TokenStream,
    pub(super) resume_body: TokenStream,
    pub(super) task_work_body: TokenStream,
    pub(super) cancel_one_body: TokenStream,
}

impl Tasks {
    /// Builds task operations in the selected native protocol.
    pub(super) fn build(
        paths: &Paths,
        ctx: &handle::Context<'_, '_, '_>,
        h3_tasks: &flat::Flat,
    ) -> Self {
        let [f_core, f_tasks] = ["core", "tasks"].map(local);
        let symbols = &ctx.plan.spec.state_generics;
        let n_scope = symbols.local("__scope");
        let n_task = symbols.local("__task");
        let v_never = symbols.local("never");
        let [n_build, n_parent] = symbols.locals(["__build", "__parent"]);

        let ns_fiber = &paths.fiber;
        let core = &paths.core;

        let ident = &ctx.exec.fiber;
        if ctx.exec.queued().next().is_none() {
            let absent = quote! {
                match #n_task {
                    #ident::__Never(#v_never, _) => match *#v_never {},
                }
            };
            return Self {
                h3_drive_body: paths.h3().map_or_else(TokenStream::new, |_| {
                    quote! {
                        if #n_build { #n_parent.wake(); }
                        #core::o3::mem::quota::Admission::Empty
                    }
                }),
                h3_selected: h3_selected(paths, ctx, h3_tasks),
                resume_body: absent,
                task_work_body: quote!(false),
                cancel_one_body: quote! {
                    match #n_task {
                        #ident::__Never(#v_never, _) => match #v_never {},
                    }
                },
            };
        }
        let drive = match paths.h3() {
            Some(_) => h3_drive(paths, ctx),
            None => TokenStream::new(),
        };
        let work = quote!(match self
            .project_ref()
            .#f_core
            .project_ref()
            .#f_tasks
            .as_pin_ref()
            .owners()
            .readiness(#n_scope)
        {
            #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Ready
            | #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Pending => true,
            #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Idle => false,
        });
        let one = h3_operation(paths, ctx, h3_tasks, true);
        let resume = h3_operation(paths, ctx, h3_tasks, false);
        Self {
            h3_drive_body: drive,
            h3_selected: h3_selected(paths, ctx, h3_tasks),
            resume_body: resume,
            task_work_body: work,
            cancel_one_body: one,
        }
    }
}

fn h2_fixed_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
    request: &TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let carrier = names.local("__connection");
    let account = names.local("__account");
    let flat = &queued.ty;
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
                #native.poll_fixed::<#request, _, #flat, #route, _, #case, _, #count>(
                    #selected, #cx, #permit, #quota,
                    #phase::#done, #publish,
                    #requests, #account, #registry, #index, #carrier, #limits,
                )
            }
        },
    }
}

fn h2_stream_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
    request: &TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let carrier = names.local("__connection");
    let account = names.local("__account");
    let flat = &queued.ty;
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
                #native.poll_stream::<#request, _, #flat, #route, _, #future_c, #end, #head_c, _, #count>(
                    #selected, #cx, #permit, #head_c::Value,
                    #phase::Task, #quota, #publish,
                    #requests, #account, #registry, #index, #carrier, #limits,
                )
            }
        },
        #project::#head_v { .. } =>
            #native.poll_head::<#request,#flat>(#selected, #cx, #permit, #index),
    }
}

fn h2_body_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
    request: &TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let carrier = names.local("__connection");
    let account = names.local("__account");
    let flat = &queued.ty;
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
                #native.poll_body::<#request, _, #flat, #actual, #case, _, #count>(
                    #selected, #cx, #permit, #quota,
                    #phase::Body, #phase::End, #publish,
                    #requests, #account, #registry, #index, #carrier, #limits,
                )
            }
        },
    }
}

pub(super) fn h2(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    request: &proc_macro2::TokenStream,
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
                arms.extend(h2_stream_selected(paths, context, queued, task, request));
            } else {
                arms.extend(h2_fixed_selected(paths, context, queued, task, request));
            }
        }
        if task.route.entry.method != route::Method::Head
            && (task.is_stream()
                || matches!(task.route.mode, crate::app::serve::Mode::Stream { .. }))
        {
            arms.extend(h2_body_selected(paths, context, queued, task, request));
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
                    <#end as #h2::server::task::raw::Terminal<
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

fn h3_drive(paths: &Paths, context: &handle::Context<'_, '_, '_>) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let [
        this,
        conns,
        life,
        build,
        parent,
        work,
        driver,
        tasks,
        item,
        selected,
        cx,
        permit,
        now,
    ] = names.locals([
        "this",
        "__conns",
        "__life",
        "__build",
        "__parent",
        "__work",
        "__driver",
        "__tasks",
        "__item",
        "__selected",
        "__cx",
        "__permit",
        "__now",
    ]);
    let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
    let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
        quote!(#this.#f_quotas)
    } else {
        quote!(&mut ())
    };
    let schedule = quote!(#fiber::dope::core::executor::task::storage::fixed::schedule);
    let ready = quote!(#fiber::dope::core::driver::schedule::ready);
    quote! {
        let #this = self.project().#f_core.project();
        let #now = #driver.driver_ref().clock().now();
        let mut #tasks = #this.#f_tasks.scope();
        let #item = match #tasks.as_mut().select(#ready::task::owner::Scope::Any, #work) {
            #schedule::result::Selection::Idle => {
                if #build { #parent.wake(); }
                return #core::o3::mem::quota::Admission::Empty;
            }
            #schedule::result::Selection::Yielded => {
                if #build { #parent.wake(); }
                return #core::o3::mem::quota::Admission::Exhausted;
            }
            #schedule::result::Selection::Ready(#item) => #item,
        };
        let (#selected, #cx, #permit) = #item.into_parts(#driver);
        #core::o3::mem::quota::Admission::Item(Self::poll_task(
            #selected, #cx, #permit, #quotas, #conns, #life, #build, #parent, #now,
        ))
    }
}

fn h3_fixed_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
    fiber: &serve::Fiber<'_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let route = task.route();
    let phase = &queued.name;
    let view = format_ident!("{}Projection", phase);
    let variant = task.phase("Future");
    let case = flat::case(phase, &variant);
    let streams = fiber.stream;
    let [
        selected,
        cx,
        permit,
        quotas,
        conns,
        life,
        build,
        parent,
        now,
    ] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__conns",
        "__life",
        "__build",
        "__parent",
        "__now",
    ]);
    let (count, quota) = flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    quote! {
        #view::#variant { .. } => {
            let #selected = #core::o3::mem::Lease::open(
                unsafe { #selected.into_parts().0.project::<#case>() }, (),
            );
            Self::poll_fixed::<#route, _, _, #case, _, _, _, _, _, #count, #streams>(
                #selected, #cx, #permit, #quota,
                #conns, #life, #build, #parent, #now,
            )
        },
    }
}

fn h3_stream_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: serve::Task<'_, '_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let route = task.route();
    let phase = &queued.name;
    let view = format_ident!("{}Projection", phase);
    let wait_tag = task.phase("Future");
    let body_tag = task.phase("Body");
    let wait_key = flat::case(phase, &wait_tag);
    let body_key = flat::case(phase, &body_tag);
    let [
        selected,
        cx,
        permit,
        quotas,
        conns,
        life,
        build,
        parent,
        now,
    ] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__conns",
        "__life",
        "__build",
        "__parent",
        "__now",
    ]);
    let (count, quota) = flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    let first = task.is_stream().then(|| {
        quote! {
            #view::#wait_tag { .. } => {
                let #selected = #core::o3::mem::Lease::open(
                    unsafe { #selected.into_parts().0.project::<#wait_key>() }, (),
                );
                Self::poll_stream::<#route, _, _, #wait_key, _, _, _, _, _, #body_key, #count>(
                    #selected, #cx, #permit, #body_key::Value,
                    #quota, #conns, #life, #build, #parent, #now,
                )
            },
        }
    });
    quote! {
        #first
        #view::#body_tag { .. } => {
            let #selected = #core::o3::mem::Lease::open(
                unsafe { #selected.into_parts().0.project::<#body_key>() }, (),
            );
            Self::poll_body::<_, #body_key, _, _, _, _, _, #count>(
                #selected, #cx, #permit, #quota,
                #conns, #life, #build, #parent, #now,
            )
        },
    }
}
fn h3_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let h3 = &paths.h3;
    let id = names.ident("__H3_ID");
    let [observer, rotation, deadline, bytes, auth] = names.idents([
        "__Observer",
        "__Lifetime",
        "__Deadline",
        "__Buffer",
        "__Auth",
    ]);
    let [plane, call, scope, turn] = names.lives(["__plane", "__call", "__scope", "__turn"]);
    let [
        selected,
        cx,
        permit,
        quotas,
        conns,
        life,
        build,
        parent,
        now,
        value,
    ] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__conns",
        "__life",
        "__build",
        "__parent",
        "__now",
        "__value",
    ]);
    let task_ns = quote!(#fiber::dope::core::executor::task);
    let schedule = quote!(#task_ns::storage::fixed::schedule);
    let count = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let quota_ty = if count == 0 {
        quote!(())
    } else {
        quote!([u32; #count])
    };
    let conn_ty = quote!(#h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>);
    let target = quote!(#h3::manifold::server::Handle<'d, #id>);
    let queue_ty = if context.exec.queued().next().is_none() {
        quote!(::core::convert::Infallible)
    } else {
        queued.ty.clone()
    };
    let mut poll = TokenStream::new();
    for task in context.exec.queued() {
        let streams = task.route.entry.method != route::Method::Head
            && (task.is_stream() || matches!(task.route.mode, serve::Mode::Stream { .. }));
        if let serve::Mode::Fiber { fiber: kind, .. } = &task.route.mode {
            if !streams {
                poll.extend(h3_fixed_selected(paths, context, queued, task, kind));
            }
        }
        if streams {
            poll.extend(h3_stream_selected(paths, context, queued, task));
        }
    }
    let poll = if context.exec.queued().next().is_none() {
        quote!(match *#selected.parts_mut().0.value().as_ref().get_ref() {})
    } else {
        quote! {
            let #value = #selected.parts_mut().0.value();
            match #value.project() { #poll }
        }
    };
    quote! {
        type Queued = #queue_ty;
        type Quotas = #quota_ty;
        fn poll_task<#plane, #call, #scope, #turn,
            #observer, #rotation, #deadline, #bytes, #auth>(
            mut #selected: #core::o3::mem::Lease<
                #schedule::raw::Record<#plane, 'd, Self::Queued, #target, #schedule::ready::owned::Dequeued<#plane, 'd, #target>>,
                #core::o3::mem::lease::Open,
            >,
            #cx: #task_ns::context::Context<#call, 'd>,
            #permit: #fiber::dope::core::driver::schedule::app::Permit<#turn, 'd>,
            #quotas: &mut Self::Quotas,
            #conns: #h3::quic::runtime::mux::router::Set<
                #scope, 'd, #auth,
                #h3::manifold::server::Session<'d, Self, #id, #rotation, #deadline, #observer::Retention>,
                #id, #bytes,
            >,
            #life: &mut #observer, #build: bool,
            #parent: #fiber::dope::core::driver::schedule::ready::Target<'d>,
            #now: #fiber::dope::core::driver::schedule::clock::Moment<'d>,
        ) -> #fiber::dope::core::driver::schedule::app::step::Flow
        where
            'd: #call, #turn: #call,
            #observer: #core::life::Mode<#conn_ty, #h3::quic::wire::stream::Id>
                + #h3::manifold::server::failure::Sink<#conn_ty>,
            #observer::Retention: #h3::quic::stream::release::Mode,
            #rotation: #h3::manifold::server::rotation::Policy<'d>,
            #deadline: #h3::manifold::server::deadline::state::State<'d>,
            #bytes: #h3::quic::stream::Retain<'d>,
            #auth: #h3::quic::runtime::mux::auth::Mode<
                'd, #id, Identity = #h3::quic::conn::id::Driver<'d>,
            >,
        { #poll }
    }
}
fn h3_operation(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    cancel: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let [this, task, scope, entry] = names.locals(["this", "__task", "__scope", "__entry"]);
    let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
    let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
        quote!(#this.#f_quotas)
    } else {
        quote!(&mut ())
    };
    let method = if cancel {
        quote! {
            if let Some(#entry) = #scope.entry(&#task) {
                <Self::Queued as #core::manifold::task::Storage<'d>>::cancel(#entry, #quotas);
            }
        }
    } else {
        let view = format_ident!("{}Projection", queued.name);
        let held = names.local("__held");
        let mut arms = TokenStream::new();
        for task in context.exec.queued() {
            let future = task.phase("Future");
            let body = task.phase("Body");
            if matches!(task.route.mode, serve::Mode::Fiber { .. }) {
                arms.extend(quote! {
                    #view::#future { .. } => ::core::ops::ControlFlow::Break(()),
                });
            }
            if task.route.entry.method != route::Method::Head
                && (task.is_stream() || matches!(task.route.mode, serve::Mode::Stream { .. }))
            {
                arms.extend(quote! {
                    #view::#body { held: #held, .. } => {
                        *#held = false;
                        #entry.wake();
                        ::core::ops::ControlFlow::Continue(())
                    },
                });
            }
        }
        quote! {
            match #scope.entry(#task) {
                Some(mut #entry) => match #entry.value().project() { #arms },
                None => ::core::ops::ControlFlow::Break(()),
            }
        }
    };
    quote! {
        let #this = self.project().#f_core.project();
        let mut #scope = #this.#f_tasks.scope();
        #method
    }
}
