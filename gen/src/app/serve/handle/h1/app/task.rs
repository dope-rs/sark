use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        route::Method,
        serve::{
            Fiber, Mode, Task,
            flat::{self, Flat},
            handle::{Context, H1Plan},
        },
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) fn pending_type(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
) -> TokenStream {
    let fiber = &paths.fiber;
    let core = &paths.core;
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let mode = names.ident("__M");
    let id = names.ident("__ID");
    let bound = &plan.egress_bound;
    quote!((
        #fiber::dope::manifold::network::conn::egress::NonEmpty<
            #core::manifold::Content<'d, #h1::session::output::Frame<'d>>, #bound
        >,
        <#mode as #core::life::sequence::Mode<
            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>
        >>::TransportTag,
    ))
}

fn response_arm(
    context: &Context<'_, '_, '_>,
    task: Task<'_, '_>,
    source: &Fiber<'_>,
    stored: bool,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let mode = names.ident("__M");
    let phase = flat::name(spec, false);
    let project = quote::format_ident!("{}Projection", phase);
    let variant = task.phase(if stored { "Head" } else { "Future" });
    let future = &source.future;
    let route = task.route();
    let [
        member,
        parent,
        child,
        id,
        response,
        output,
        quotas,
        life,
        exchange,
        date,
        ctx,
        driver,
        polling,
    ] = names.locals([
        "member",
        "parent",
        "child",
        "id",
        "response",
        "output",
        "quotas",
        "lifecycle",
        "exchange",
        "date",
        "ctx",
        "driver",
        "poll_future",
    ]);
    let activate = names.ident("__ACTIVATE_ONLY");
    let (_, quota) = flat::quota(task.quota(), quote!(#quotas));
    let fresh = !stored;
    let streams = task.is_stream();
    let case = flat::case(&phase, &task.phase("Task"));
    let stream = if streams && task.route.entry.method != Method::Head {
        quote!((#case,))
    } else {
        quote!(())
    };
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
        #project::#variant { #field: #child, id: #id, response: #response } => {
            let #child = #pointer;
            let #id = ::core::ptr::from_ref(&*#id);
            let #response = ::core::ptr::from_ref(&*#response);
            unsafe {
                #output.complete::<
                    #activate, #fresh, #streams, _, #identity, #wire, #mode, Self,
                    #future, _, #route, _, _, _, _>(
                    #member, #child, #id, #response,
                    #parent, #case, #stream, #quota,
                    #life, #exchange,
                    #date, #ctx, #driver, #polling,
                )
            }
        }
    }
}

fn stream_arm(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    task: Task<'_, '_>,
    ended: bool,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let phase = flat::name(spec, false);
    let project = quote::format_ident!("{}Projection", phase);
    let end = flat::end(task);
    let end_case = flat::case(&phase, &end);
    let variant = if ended { end } else { task.phase("Body") };
    let [
        member,
        parent,
        child,
        output,
        quotas,
        life,
        exchange,
        ctx,
        driver,
    ] = names.locals([
        "member",
        "parent",
        "child",
        "output",
        "quotas",
        "lifecycle",
        "exchange",
        "ctx",
        "driver",
    ]);
    let activate = names.ident("__ACTIVATE_ONLY");
    let (_, quota) = flat::quota(task.quota(), quote!(#quotas));
    if ended {
        return quote! {
            #project::#variant {} => unsafe {
                #output.active.poll_end::<#activate, _, _, _, _, _, _, _>(
                    #member, #quota, #life, &mut #output.session, #exchange,
                    &mut #output.connection, #ctx, #driver,
                )
            },
        };
    }
    let route = task.route();
    let state = spec.state.ty();
    let core = &paths.core;
    let stream = quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>);
    let kind = quote!(<#route as #core::manifold::Route<#state>>::Kind);
    let fresh = !task.is_stream();
    let counter = names.local("counter");
    quote! {
        #project::#variant { stream: #child, counter: #counter } => {
            let #child = ::core::ptr::NonNull::from(unsafe { #child.get_unchecked_mut() });
            let #counter = ::core::ptr::NonNull::from(#counter);
            unsafe {
                #output.active.poll::<#activate, #fresh, _, #stream, #kind, _, _, _, _, _, _, _>(
                    #member, #child, #counter, #parent, #end_case,
                    #quota, #life, &mut #output.session, #exchange,
                    &mut #output.connection, #ctx, #driver,
                )
            }
        }
    }
}

pub(super) fn poll_selected(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    flat: &Flat,
) -> TokenStream {
    if !plan.has_tasks() {
        return TokenStream::new();
    }
    let names = &context.plan.spec.state_generics;
    let [member, parent] = names.locals(["member", "parent"]);
    let mut arms = Vec::new();
    let mut ends = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        if let Mode::Fiber { fiber, .. } = &task.route.mode {
            arms.push(response_arm(context, task, fiber, false));
            arms.push(response_arm(context, task, fiber, true));
        }
        if task.route.entry.method != Method::Head
            && (task.is_stream() || matches!(task.route.mode, Mode::Stream { .. }))
        {
            arms.push(stream_arm(paths, context, task, false));
            let end = flat::end(task);
            if !ends.contains(&end) {
                arms.push(stream_arm(paths, context, task, true));
                ends.push(end);
            }
        }
    }
    let layout = &flat.ty;
    quote! {
        let #parent: ::core::ptr::NonNull<#layout> = ::core::ptr::NonNull::from(unsafe {
            #member.value().get_unchecked_mut()
        });
        match unsafe {
            ::core::pin::Pin::new_unchecked(&mut *#parent.as_ptr())
        }.project() { #(#arms)* }
    }
}

pub(super) fn cancel_selected(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
) -> TokenStream {
    if !plan.has_tasks() {
        return TokenStream::new();
    }
    let names = &context.plan.spec.state_generics;
    let h1 = &paths.h1;
    let phase = flat::name(context.plan.spec, false);
    let [active, member, life, exchange, quotas] =
        names.locals(["active", "member", "lifecycle", "exchange", "quotas"]);
    let mut arms = Vec::new();
    let mut ends = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        let (_, quota) = flat::quota(task.quota(), quote!(#quotas));
        let mut phases = Vec::new();
        if matches!(task.route.mode, Mode::Fiber { .. }) {
            phases.push((task.phase("Future"), false));
            phases.push((task.phase("Head"), true));
        }
        if task.route.entry.method != Method::Head
            && (task.is_stream() || matches!(task.route.mode, Mode::Stream { .. }))
        {
            phases.push((task.phase("Body"), task.is_stream()));
            let end = flat::end(task);
            if !ends.contains(&end) {
                phases.push((end.clone(), true));
                ends.push(end);
            }
        }
        for (variant, staged) in phases {
            arms.push(quote! {
                #phase::#variant { .. } => <Self::Activity as #h1::session::output::Activity>::cancel::<#staged, _, _, _, _>(
                    #active, #member, #quota, #life, #exchange,
                ),
            });
        }
    }
    quote!(match #member.get() { #(#arms)* })
}

pub(super) fn methods(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    flat: &Flat,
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
    let activate = names.ident("__ACTIVATE_ONLY");
    let [
        this,
        date,
        output,
        ctx,
        driver,
        life,
        active,
        tasks,
        quotas,
        exchange,
        polling,
        member,
        id_value,
    ] = names.locals([
        "this",
        "date",
        "output",
        "ctx",
        "driver",
        "lifecycle",
        "active",
        "tasks",
        "quotas",
        "exchange",
        "poll_future",
        "member",
        "id",
    ]);
    let [f_tasks, f_quotas] = ["tasks", "quotas"].map(local);
    let enabled = plan.has_tasks();
    let count = context.plan.quotas.len();
    let credits = if count == 0 {
        quote!(())
    } else {
        quote!([u32; #count])
    };
    let slot = if enabled {
        flat.ty.clone()
    } else {
        quote!(::core::convert::Infallible)
    };
    let quota = if count == 0 {
        quote!(&mut ())
    } else {
        quote!(#this.#f_quotas)
    };
    let poll = if enabled {
        quote! {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().scope();
            #output.poll::<
                #activate, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                #identity, #wire, #mode, Self,
            >(
                &mut #tasks, #quota, #life, #date,
                #ctx, #driver, #polling,
            )
        }
    } else {
        quote!(::core::ops::ControlFlow::Continue(()))
    };
    let close = if enabled {
        quote! {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().scope();
            #output.cancel::<
                { ::core::primitive::u32::MAX as ::core::primitive::usize },
                #wire, #mode, Self,
            >(&mut #tasks, #quota, #life, #id_value);
        }
    } else {
        TokenStream::new()
    };
    let selected = if enabled {
        poll_selected(paths, context, plan, flat)
    } else {
        quote!(match *#member.get() {})
    };
    let canceled = if enabled {
        cancel_selected(paths, context, plan)
    } else {
        quote!(match *#member.get() {})
    };
    let id = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let ex_id = quote!(#core::life::exchange::Id<#id, u64>);
    let response = quote!(#h1::session::output::raw::Response<
        'd, Self::Activity, <#mode as #core::life::sequence::Mode<#id>>::Session,
    >);
    quote! {
        type Task = #slot;
        type Quotas = #credits;

        fn poll<const #activate: bool>(
            self: ::core::pin::Pin<&mut Self>,
            #output: &mut #response, #life: &mut #mode,
            #date: &#h1::server::date::Clock, #ctx: &mut #native,
            #driver: &mut #fiber::dope::core::driver::Local<'d>,
            #polling: bool,
        ) -> ::core::ops::ControlFlow<()> { #poll }

        fn cancel(
            self: ::core::pin::Pin<&mut Self>,
            #output: &mut #response, #life: &mut #mode, #id_value: #id,
        ) { #close }

        fn poll_slot<const #activate: bool>(
            mut #member: #http::o3::depot::arena::slab::raw::Anchored<'_, Self::Task, #identity>,
            #output: &mut #response,
            #quotas: &mut Self::Quotas, #life: &mut #mode,
            #date: &#h1::server::date::Clock, #ctx: &mut #native,
            #driver: &mut #fiber::dope::core::driver::Local<'d>,
            #polling: bool, #exchange: #ex_id,
        ) -> ::core::ops::ControlFlow<()> { #selected }

        fn cancel_slot(
            #member: #http::o3::depot::arena::slab::raw::Anchored<'_, Self::Task, #identity>,
            #active: &mut Self::Activity, #quotas: &mut Self::Quotas,
            #life: &mut #mode, #exchange: Option<#ex_id>,
        ) { #canceled }
    }
}
