use proc_macro2::TokenStream;
use quote::quote;

use crate::runtime::paths::Paths;

pub(super) fn pending_type(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
) -> TokenStream {
    let fiber = &paths.fiber;
    let core = &paths.core;
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let mode = names.ident("__M");
    let id = names.ident("__ID");
    let bound = &plan.egress_bound;
    quote!((
        #fiber::dope::manifold::network::connection::egress::NonEmpty<
            #h1::server::payload::Frame<'d>, #bound
        >,
        <#mode as #core::life::sequence::Mode<
            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>
        >>::TransportTag,
    ))
}

fn response_arm(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    task: crate::app::serve::Task<'_, '_>,
    source: &crate::app::serve::Fiber<'_>,
    stored: bool,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let h1 = &paths.h1;
    let phase = crate::app::serve::flat::name(spec, false);
    let projection = quote::format_ident!("{}Projection", phase);
    let variant = task.phase(if stored { "Head" } else { "Future" });
    let future = &source.future;
    let route = task.route();
    let [
        member,
        parent,
        child,
        id,
        response,
        active,
        quotas,
        lifecycle,
        session,
        exchange,
        deferred,
        deferred_action,
        date,
        ctx,
        driver,
        poll_future,
    ] = names.locals([
        "member",
        "parent",
        "child",
        "id",
        "response",
        "active",
        "quotas",
        "lifecycle",
        "session",
        "exchange",
        "deferred",
        "deferred_action",
        "date",
        "ctx",
        "driver",
        "poll_future",
    ]);
    let activation = names.ident("__ACTIVATE_ONLY");
    let (_, quota) = crate::app::serve::flat::quota(task.quota(), quote!(#quotas));
    let fresh = !stored;
    let streaming = task.is_stream();
    let destination = crate::app::serve::flat::destination(context.plan.spec);
    let slot = task.slot();
    let (field, pointer) = if stored {
        (
            quote!(completed),
            quote!(::core::ptr::NonNull::from(#child).cast::<()>()),
        )
    } else {
        (
            quote!(future),
            quote!(::core::ptr::NonNull::from(unsafe { #child.get_unchecked_mut() }).cast::<()>()),
        )
    };
    quote! {
        #projection::#variant { #field: #child, id: #id, response: #response } => {
            let #child = #pointer;
            let #id = ::core::ptr::from_ref(&*#id);
            let #response = ::core::ptr::from_ref(&*#response);
            unsafe {
                #h1::session::raw::poll_task::<#activation, #fresh, #streaming, _,
                    #future, _, _, #route, _, _, _, _, _, _, _, _, #destination<_, #slot>>(
                    #member, #child, #id, #response,
                    #destination::<_, #slot>::from(#parent), #active, #quota,
                    #lifecycle, #session, #exchange, #deferred, #deferred_action,
                    #date, #ctx, #driver, #poll_future,
                )
            }
        }
    }
}

fn stream_arm(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    task: crate::app::serve::Task<'_, '_>,
    ended: bool,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let h1 = &paths.h1;
    let phase = crate::app::serve::flat::name(spec, false);
    let projection = quote::format_ident!("{}Projection", phase);
    let end = crate::app::serve::flat::end(task);
    let variant = if ended { end } else { task.phase("Body") };
    let [
        member,
        parent,
        child,
        active,
        quotas,
        lifecycle,
        session,
        exchange,
        deferred,
        ctx,
        driver,
    ] = names.locals([
        "member",
        "parent",
        "child",
        "active",
        "quotas",
        "lifecycle",
        "session",
        "exchange",
        "deferred",
        "ctx",
        "driver",
    ]);
    let activation = names.ident("__ACTIVATE_ONLY");
    let (_, quota) = crate::app::serve::flat::quota(task.quota(), quote!(#quotas));
    if ended {
        return quote! {
            #projection::#variant {} => unsafe {
                #h1::session::raw::poll_stream_end::<#activation, _, _, _, _, _, _, _, _>(
                    #member, #active, #quota, #lifecycle, #session, #exchange, #deferred, #ctx, #driver,
                )
            },
        };
    }
    let route = task.route();
    let state = spec.state.ty();
    let core = &paths.core;
    let stream = quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>);
    let fresh = !task.is_stream();
    let destination = crate::app::serve::flat::destination(context.plan.spec);
    let slot = task.slot();
    quote! {
        #projection::#variant { stream: #child } => {
            let #child = ::core::ptr::NonNull::from(unsafe { #child.get_unchecked_mut() });
            unsafe {
                #h1::session::raw::poll_stream::<#activation, #fresh, _, #stream, _, _, _, _, _, _, _, _, #destination<_, #slot>>(
                    #member, #child, #destination::<_, #slot>::from(#parent),
                    #active, #quota, #lifecycle, #session, #exchange, #deferred, #ctx, #driver,
                )
            }
        }
    }
}

pub(super) fn poll_selected(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    flat: &crate::app::serve::flat::Flat,
) -> TokenStream {
    if !plan.has_tasks() {
        return TokenStream::new();
    }
    let names = &context.plan.spec.state_generics;
    let [member, parent] = names.locals(["member", "parent"]);
    let mut arms = Vec::new();
    let mut ends = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        if let crate::app::serve::Mode::Fiber { fiber, .. } = &task.route.mode {
            arms.push(response_arm(paths, context, task, fiber, false));
            arms.push(response_arm(paths, context, task, fiber, true));
        }
        if task.route.entry.method != crate::app::route::Method::Head
            && (task.is_stream()
                || matches!(task.route.mode, crate::app::serve::Mode::Stream { .. }))
        {
            arms.push(stream_arm(paths, context, task, false));
            let end = crate::app::serve::flat::end(task);
            if !ends.contains(&end) {
                arms.push(stream_arm(paths, context, task, true));
                ends.push(end);
            }
        }
    }
    let flat_type = &flat.ty;
    quote! {
        let #parent: ::core::ptr::NonNull<#flat_type> = ::core::ptr::NonNull::from(unsafe {
            #member.value().get_unchecked_mut()
        });
        match unsafe {
            ::core::pin::Pin::new_unchecked(&mut *#parent.as_ptr())
        }.project() { #(#arms)* }
    }
}

pub(super) fn cancel_selected(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
) -> TokenStream {
    if !plan.has_tasks() {
        return TokenStream::new();
    }
    let names = &context.plan.spec.state_generics;
    let h1 = &paths.h1;
    let phase = crate::app::serve::flat::name(context.plan.spec, false);
    let [active, member, lifecycle, exchange, quotas] =
        names.locals(["active", "member", "lifecycle", "exchange", "quotas"]);
    let mut arms = Vec::new();
    let mut ends = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        let (_, quota) = crate::app::serve::flat::quota(task.quota(), quote!(#quotas));
        let mut phases = Vec::new();
        if matches!(task.route.mode, crate::app::serve::Mode::Fiber { .. }) {
            phases.push((task.phase("Future"), false));
            phases.push((task.phase("Head"), true));
        }
        if task.route.entry.method != crate::app::route::Method::Head
            && (task.is_stream()
                || matches!(task.route.mode, crate::app::serve::Mode::Stream { .. }))
        {
            phases.push((task.phase("Body"), task.is_stream()));
            let end = crate::app::serve::flat::end(task);
            if !ends.contains(&end) {
                phases.push((end.clone(), true));
                ends.push(end);
            }
        }
        for (variant, staged) in phases {
            arms.push(quote! {
                #phase::#variant { .. } => #h1::session::raw::cancel_task::<_, _, _, _, _, #staged, _>(
                    #member, #active, #quota, #lifecycle, #exchange,
                ),
            });
        }
    }
    quote!(match #member.get() { #(#arms)* })
}

pub(super) fn methods(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    flat: &crate::app::serve::flat::Flat,
    connection: &TokenStream,
    native: &TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let mode = names.ident("__M");
    let activation = names.ident("__ACTIVATE_ONLY");
    let [
        this,
        date,
        app_state,
        ctx,
        driver,
        lifecycle,
        session,
        active,
        deferred,
        tasks,
        quotas,
        exchange,
        poll_future,
        deferred_action,
        member,
        id_value,
    ] = names.locals([
        "this",
        "date",
        "app_state",
        "ctx",
        "driver",
        "lifecycle",
        "session",
        "active",
        "deferred",
        "tasks",
        "quotas",
        "exchange",
        "poll_future",
        "deferred_action",
        "member",
        "id",
    ]);
    let [f_tasks, f_quotas] = ["tasks", "quotas"].map(crate::macros::tokens::local);
    let has_tasks = plan.has_tasks();
    let quota_count = context
        .exec
        .tasks()
        .iter()
        .filter(|task| task.quota().is_some())
        .count();
    let quota_type = if quota_count == 0 {
        quote!(())
    } else {
        quote!([u32; #quota_count])
    };
    let task_type = if has_tasks {
        flat.ty.clone()
    } else {
        quote!(::core::convert::Infallible)
    };
    let quota = if quota_count == 0 {
        quote!(&mut ())
    } else {
        quote!(#this.#f_quotas)
    };
    let poll = if has_tasks {
        quote! {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().scope();
            #h1::session::drive::poll::<
                #activation, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                #identity, #wire, #mode, Self,
            >(
                &mut #tasks, #quota, #app_state, #lifecycle, #date,
                #ctx, #driver, #poll_future,
            )
        }
    } else {
        quote!(::core::ops::ControlFlow::Continue(()))
    };
    let close = if has_tasks {
        let method = if plan.streaming {
            quote!(cancel_stream)
        } else {
            quote!(cancel)
        };
        let execution = plan.streaming.then(|| quote!(Self::Mode,));
        quote! {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().scope();
            #h1::session::drive::#method::<
                { ::core::primitive::u32::MAX as ::core::primitive::usize },
                #identity, #wire, #mode, #execution Self,
            >(&mut #tasks, #quota, #app_state, #lifecycle, #id_value);
        }
    } else {
        TokenStream::new()
    };
    let selected = if has_tasks {
        poll_selected(paths, context, plan, flat)
    } else {
        quote!(match *#member.get() {})
    };
    let cancelled = if has_tasks {
        cancel_selected(paths, context, plan)
    } else {
        quote!(match *#member.get() {})
    };
    let id = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let exchange_type = quote!(#core::life::exchange::Id<#id, u64>);
    quote! {
        type Task = #task_type;
        type Quotas = #quota_type;

        fn poll<const #activation: bool>(
            self: ::core::pin::Pin<&mut Self>,
            #app_state: &mut #connection, #lifecycle: &mut #mode,
            #date: &#h1::server::date::Clock, #ctx: &mut #native,
            #driver: &mut #fiber::dope::core::driver::Local<'d>,
            #poll_future: bool,
        ) -> ::core::ops::ControlFlow<()> { #poll }

        fn cancel(
            self: ::core::pin::Pin<&mut Self>,
            #app_state: &mut #connection, #lifecycle: &mut #mode, #id_value: #id,
        ) { #close }

        fn poll_selected<const #activation: bool>(
            mut #member: #http::o3::depot::arena::slab::raw::Anchored<'_, Self::Task, #identity>,
            #active: &mut Self::Activity, #session: &mut <#mode as #core::life::sequence::Mode<#id>>::Session,
            #deferred: &mut #h1::wire::head::Connection,
            #deferred_action: &mut Option<#http::payload::fixed::Body<'d>>,
            #quotas: &mut Self::Quotas, #lifecycle: &mut #mode,
            #date: &#h1::server::date::Clock, #ctx: &mut #native,
            #driver: &mut #fiber::dope::core::driver::Local<'d>,
            #poll_future: bool, #exchange: #exchange_type,
        ) -> ::core::ops::ControlFlow<()> { #selected }

        fn cancel_selected(
            #member: #http::o3::depot::arena::slab::raw::Anchored<'_, Self::Task, #identity>,
            #active: &mut Self::Activity, #quotas: &mut Self::Quotas,
            #lifecycle: &mut #mode, #exchange: Option<#exchange_type>,
        ) { #cancelled }
    }
}
