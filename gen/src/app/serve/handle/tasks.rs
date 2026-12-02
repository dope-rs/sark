use crate::{
    app::serve::{flat, handle},
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) struct Tasks {
    pub(super) h3_drive_body: proc_macro2::TokenStream,
    pub(super) h3_selected: proc_macro2::TokenStream,
    pub(super) resume_body: proc_macro2::TokenStream,
    pub(super) task_work_body: proc_macro2::TokenStream,
    pub(super) try_wake_body: proc_macro2::TokenStream,
    pub(super) cancel_one_body: proc_macro2::TokenStream,
}

impl Tasks {
    /// Builds task operations in the selected native protocol.
    pub(super) fn build(
        paths: &Paths,
        ctx: &handle::Context<'_, '_, '_>,
        h3_queued: &flat::Flat,
    ) -> Self {
        let [f_core, f_tasks] = ["core", "tasks"].map(local);
        let symbols = &ctx.plan.spec.state_generics;
        let n_scope = symbols.local("__scope");
        let n_task = symbols.local("__task");
        let v_never = symbols.local("never");
        let [n_build, n_parent] = symbols.locals(["__build", "__parent"]);
        use quote::quote;

        let ns_fiber = &paths.fiber;

        let ident = &ctx.exec.fiber;
        if ctx.exec.queued().next().is_none() {
            let absent = quote! {
                match #n_task {
                    #ident::__Never(#v_never, _) => match *#v_never {},
                }
            };
            return Self {
                h3_drive_body: paths.h3().map_or_else(
                    proc_macro2::TokenStream::new,
                    |h3| quote!(#h3::manifold::server::task::idle(#n_build, #n_parent)),
                ),
                h3_selected: h3_selected(paths, ctx, h3_queued),
                resume_body: absent,
                task_work_body: quote!(false),
                try_wake_body: quote!(false),
                cancel_one_body: quote! {
                    match #n_task {
                        #ident::__Never(#v_never, _) => match #v_never {},
                    }
                },
            };
        }
        let h3_drive_body = match paths.h3() {
            Some(_) => h3_drive(paths, ctx),
            None => proc_macro2::TokenStream::new(),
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
        let probe = quote! {
            match self.project()
                .#f_core
                .project()
                .#f_tasks
                .as_mut()
                .scope()
                .as_mut()
                .try_wake(#n_scope)
            {
                #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Ready
                | #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Pending => {
                    true
                }
                #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Idle => false,
            }
        };
        let one = h3_operation(paths, ctx, true);
        let resumption = h3_operation(paths, ctx, false);
        Self {
            h3_drive_body,
            h3_selected: h3_selected(paths, ctx, h3_queued),
            resume_body: resumption,
            task_work_body: work,
            try_wake_body: probe,
            cancel_one_body: one,
        }
    }
}

fn h2_fixed_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: crate::app::serve::Task<'_, '_>,
    fiber: &crate::app::serve::Fiber<'_>,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let projection = quote::format_ident!("{}Projection", queued.name);
    let phase = quote::format_ident!("{}H2IncomingPhase", spec.name);
    let completed = quote::format_ident!("{}Fixed", task.route.prepared);
    let variant = task.phase("Future");
    let case = flat::case(&queued.name, &variant);
    let actual = &fiber.future;
    let route = task.route();
    let [selected, cx, permit, quotas, native, published] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__native",
        "__published",
    ]);
    let (count, quota) =
        crate::app::serve::flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    quote! {
        #projection::#variant { .. } => {
            let #selected = #core::o3::mem::Lease::open(
                unsafe { #selected.into_parts().0.project::<#case>() }, (),
            );
            unsafe {
                #native.poll_fixed::<_, #actual, #case, _, #route, _, #count>(
                    #selected, #cx, #permit, #quota,
                    #phase::#completed, #published,
                )
            }
        },
    }
}

fn h2_stream_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: crate::app::serve::Task<'_, '_>,
    fiber: &crate::app::serve::Fiber<'_>,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let projection = quote::format_ident!("{}Projection", queued.name);
    let actual = &fiber.future;
    let route = task.route();
    let future_variant = task.phase("Future");
    let head_variant = task.phase("Head");
    let future_case = flat::case(&queued.name, &future_variant);
    let head_case = flat::case(&queued.name, &head_variant);
    let phase = quote::format_ident!("{}H2IncomingPhase", context.plan.spec.name);
    let [selected, cx, permit, quotas, native, published] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__native",
        "__published",
    ]);
    let (count, quota) =
        crate::app::serve::flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    quote! {
        #projection::#future_variant { .. } => {
            let #selected = #core::o3::mem::Lease::open(
                unsafe { #selected.into_parts().0.project::<#future_case>() }, (),
            );
            unsafe {
                #native.poll_stream::<_, #actual, #future_case, #head_case, _, #route, #count>(
                    #selected, #cx, #permit, #head_case::Value,
                    #phase::Task, #quota, #published,
                )
            }
        },
        #projection::#head_variant { .. } => #native.poll_head(#selected, #cx, #permit),
    }
}

fn h2_body_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: crate::app::serve::Task<'_, '_>,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let projection = quote::format_ident!("{}Projection", queued.name);
    let variant = task.phase("Body");
    let case = flat::case(&queued.name, &variant);
    let route = task.route();
    let state = context.plan.spec.state.ty();
    let actual = quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>);
    let phase = quote::format_ident!("{}H2IncomingPhase", context.plan.spec.name);
    let [selected, cx, permit, quotas, native, published] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__native",
        "__published",
    ]);
    let (count, quota) =
        crate::app::serve::flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    quote! {
        #projection::#variant { .. } => {
            let #selected = #core::o3::mem::Lease::open(
                unsafe { #selected.into_parts().0.project::<#case>() }, (),
            );
            unsafe {
                #native.poll_body::<_, #actual, #case, _, #count>(
                    #selected, #cx, #permit, #quota,
                    #phase::Body, #phase::End, #published,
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
    let [task_id, mode, report, fields] = names.idents(["__TaskID", "__M", "__P", "__F"]);
    let [plane, call, turn, row, slot, reg] =
        names.lives(["__plane", "__call", "__turn", "__row", "__slot", "__reg"]);
    let [
        selected,
        cx,
        permit,
        quotas,
        native,
        published,
        value,
        entry,
    ] = names.locals([
        "__selected",
        "__cx",
        "__permit",
        "__quotas",
        "__native",
        "__published",
        "__value",
        "__entry",
    ]);
    let task_ns = quote!(#fiber::dope::core::executor::task);
    let schedule = quote!(#task_ns::storage::fixed::schedule);
    let target = quote!(#h2::server::Target<'d, #id>);
    let connection = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #id>);
    let completed_type = if context.exec.fibers().iter().any(|(_, kind)| kind.stream) {
        let name = flat::completed(&queued.name);
        quote!(#name)
    } else {
        quote!(::core::convert::Infallible)
    };
    let [
        completed_phase,
        registry_task,
        incoming,
        native_connection,
        conn,
        mode_value,
        report_value,
    ] = names.locals([
        "__completed_phase",
        "__task",
        "__incoming",
        "__connection",
        "__conn",
        "__mode",
        "__report",
    ]);
    let mut consume_arms = proc_macro2::TokenStream::new();
    let mut arms = proc_macro2::TokenStream::new();
    for task in context.exec.queued() {
        let kind = match &task.route.mode {
            crate::app::serve::Mode::Fiber { fiber, .. } => Some(fiber),
            _ => None,
        };
        if let Some(kind) = kind {
            if kind.stream {
                arms.extend(h2_stream_selected(paths, context, queued, task, kind));
            } else {
                arms.extend(h2_fixed_selected(paths, context, queued, task, kind));
            }
        }
        if task.route.entry.method != crate::app::route::Method::Head
            && (task.is_stream()
                || matches!(task.route.mode, crate::app::serve::Mode::Stream { .. }))
        {
            arms.extend(h2_body_selected(paths, context, queued, task));
        }
        let (count, quota) = flat::quota(context.exec.queued_quota(task), quote!(#quotas));
        if let Some(_kind) = kind.filter(|kind| kind.stream) {
            let head_variant = task.phase("Head");
            let head_case = flat::case(&queued.name, &head_variant);
            let route = task.route();
            let request_id = names.local("__completed_id");
            let completed = names.local("__completed");
            let vacant = names.local("__completed_vacant");
            let consume = quote! {
                let (#core::manifold::task::Head { completed: #completed, id: #request_id, .. }, #vacant)
                    = #entry.project::<#head_case>().take();
                <#head_case as #h2::server::task::ConsumeHead<
                    'd, Self, #route, #count,
                >>::consume(
                    #vacant, #request_id, #completed, #registry_task, #incoming, #quota,
                    #native_connection, #conn, #mode_value, #report_value,
                )
            };
            consume_arms.extend(quote! {
                #completed_type::#head_variant => unsafe { #consume },
            });
        }
    }
    let poll = quote! {
        let #value = #selected.parts_mut().0.value();
        match #value.project() { #arms }
    };
    quote! {
        fn poll_selected<#plane, #call, #turn, #row, #task_id, #mode, #report, #fields>(
            mut #selected: #core::o3::mem::Lease<
                #schedule::selected::State<#plane, 'd, Self, #target, #target>,
                #core::o3::mem::lease::Open,
            >,
            #cx: #task_ns::Context<#call, 'd>,
            #permit: #fiber::dope::core::driver::schedule::app::Permit<#turn, 'd>,
            #quotas: &mut Self::Quotas,
            #native: &mut #h2::server::task::Completion<
                #row, 'd, #id, #task_id, #request, #mode, #report, #fields,
            >,
            #published: &mut bool,
        ) -> (#fiber::dope::core::driver::schedule::app::step::Flow,
            #core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>)
        where
            'd: #call,
            #turn: #call,
            #mode: #h2::server::task::Transitions<#connection>,
            #report: #h2::server::app::Response<#connection>,
            #fields: #http::field::metadata::section::rules::Policy,
        { #poll }

        unsafe fn consume_head<#slot, #reg, #row, #task_id, #mode, #report, #fields>(
            mut #entry: #schedule::Entry<#slot, 'd, Self, #target, #target>,
            #registry_task: #h2::server::task::TaskEntry<#reg, #task_id>,
            #incoming: #core::o3::depot::queue::indexed::lanes::entry::raw::Slot<
                #row, #h2::stream::Key,
                <#request as #h2::server::task::RequestTypes<'d>>::Incoming, 9, true,
            >,
            #quotas: &mut Self::Quotas,
            #native_connection: &mut #h2::conn::machine::Connection<
                'd, #h2::ServerRole, #fields, #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
            >,
            #conn: #connection,
            #mode_value: &mut #mode,
            #report_value: &mut #report,
        ) -> #core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
        where
            'd: #row,
            #mode: #h2::server::task::Transitions<#connection>,
            #report: #h2::server::app::Response<#connection>,
            #fields: #http::field::metadata::section::rules::Policy,
        {
            let #completed_phase = {
                let #value = #entry.value();
                ::core::ptr::NonNull::from(unsafe { #value.get_unchecked_mut() })
                    .cast::<#completed_type>()
            };
            match *unsafe { #completed_phase.as_ref() } { #consume_arms }
        }
    }
}

fn h3_drive(paths: &Paths, context: &handle::Context<'_, '_, '_>) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let h3 = &paths.h3;
    let id = names.ident("__H3_ID");
    let [this, conns, life, build, parent, work, driver] = names.locals([
        "this", "__conns", "__life", "__build", "__parent", "__work", "__driver",
    ]);
    let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
    let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
        quote!(#this.#f_quotas)
    } else {
        quote!(&mut ())
    };
    quote! {
        let #this = self.project().#f_core.project();
        #h3::manifold::server::task::drive::<Self, _, _, _, _, _, #id>(
            #this.#f_tasks, #quotas, #conns, #life, #build, #parent, #work, #driver,
        )
    }
}

fn h3_fixed_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: crate::app::serve::Task<'_, '_>,
    fiber: &crate::app::serve::Fiber<'_>,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let h3 = &paths.h3;
    let route = task.route();
    let phase = &queued.name;
    let projection = quote::format_ident!("{}Projection", phase);
    let variant = task.phase("Future");
    let id_type = names.ident("__H3_ID");
    let streaming = fiber.stream;
    let source = if streaming {
        let target = flat::destination(context.plan.spec);
        let slot = task.slot();
        quote!(#target::<(), #slot> { storage: () })
    } else {
        quote!(())
    };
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
        future,
        id,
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
        "__future",
        "__id",
    ]);
    let (count, quota) =
        crate::app::serve::flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    quote! {
        #projection::#variant { future: #future, id: #id } => {
            let #future = ::core::ptr::NonNull::from(unsafe { #future.get_unchecked_mut() });
            let #id = ::core::ptr::from_ref(#id);
            unsafe {
                #h3::manifold::server::task::poll_fixed::<
                    #route, _, _, Self, _, _, _, _, _, _, #id_type, #count, #streaming,
                >(
                    #selected, #cx, #permit, #future, #id, #quota, #source,
                    #conns, #life, #build, #parent, #now,
                )
            }
        },
    }
}

fn h3_stream_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    task: crate::app::serve::Task<'_, '_>,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let h3 = &paths.h3;
    let core = &paths.core;
    let state = context.plan.spec.state.ty();
    let route = task.route();
    let phase = &queued.name;
    let projection = quote::format_ident!("{}Projection", phase);
    let layout = flat::body_layout(&queued.name);
    let future_variant = task.phase("Future");
    let body_variant = task.phase("Body");
    let body_tag = flat::tag(phase, &body_variant);
    let id_type = names.ident("__H3_ID");
    let parent_type = &queued.ty;
    let stream_type = quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>);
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
        future,
        id,
        root,
        output,
        stream,
        held,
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
        "__future",
        "__id",
        "__root",
        "__output",
        "__stream",
        "__held",
    ]);
    let (count, quota) =
        crate::app::serve::flat::quota(context.exec.queued_quota(task), quote!(#quotas));
    let first = task.is_stream().then(|| {
        quote! {
            #projection::#future_variant { future: #future, id: #id } => {
                const {
                    assert!(::core::mem::size_of::<#parent_type>()
                        >= ::core::mem::size_of::<#layout<#stream_type>>());
                    assert!(::core::mem::align_of::<#parent_type>()
                        >= ::core::mem::align_of::<#layout<#stream_type>>());
                }
                let #future = ::core::ptr::NonNull::from(unsafe { #future.get_unchecked_mut() });
                let #id = ::core::ptr::from_ref(#id);
                let #output = #root.cast::<#layout<#stream_type>>();
                unsafe {
                    #h3::manifold::server::task::poll_stream::<
                        #route, _, _, Self, _, _, _, _, _, _, #id_type, #count,
                    >(
                        #selected, #cx, #permit, #future, #id,
                        ::core::ptr::addr_of_mut!((*#output.as_ptr()).stream),
                        ::core::ptr::addr_of_mut!((*#output.as_ptr()).held).cast(),
                        ::core::ptr::addr_of_mut!((*#output.as_ptr()).tag), #body_tag,
                        #quota, #conns, #life, #build, #parent, #now,
                    )
                }
            },
        }
    });
    quote! {
        #first
        #projection::#body_variant { stream: #stream, held: #held } => {
            let #stream = ::core::ptr::NonNull::from(unsafe { #stream.get_unchecked_mut() });
            let #held = ::core::ptr::from_mut(#held);
            unsafe {
                #h3::manifold::server::task::poll_body::<
                    _, Self, _, _, _, _, _, #id_type, #count,
                >(
                    #selected, #cx, #permit, #stream, #held,
                    #quota, #conns, #life, #build, #parent, #now,
                )
            }
        },
    }
}
fn h3_selected(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
) -> proc_macro2::TokenStream {
    use quote::quote;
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
        entry,
        value,
        root,
        held,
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
        "__entry",
        "__value",
        "__root",
        "__held",
    ]);
    let phase = &queued.name;
    let projection = quote::format_ident!("{}Projection", phase);
    let task_ns = quote!(#fiber::dope::core::executor::task);
    let schedule = quote!(#task_ns::storage::fixed::schedule);
    let quota_count = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let quota_type = if quota_count == 0 {
        quote!(())
    } else {
        quote!([u32; #quota_count])
    };
    let connection = quote!(#h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>);
    let target = quote!(#h3::manifold::server::Handle<'d, #id>);
    let native_entry = quote!(#schedule::Entry<'_, 'd, Self::Queued, #target, #target>);
    let queued_type = if context.exec.queued().next().is_none() {
        quote!(::core::convert::Infallible)
    } else {
        queued.ty.clone()
    };
    let mut poll = proc_macro2::TokenStream::new();
    let mut resume = proc_macro2::TokenStream::new();
    for task in context.exec.queued() {
        let future = task.phase("Future");
        let body = task.phase("Body");
        let streaming = task.route.entry.method != crate::app::route::Method::Head
            && (task.is_stream()
                || matches!(task.route.mode, crate::app::serve::Mode::Stream { .. }));
        if let crate::app::serve::Mode::Fiber { fiber: kind, .. } = &task.route.mode {
            resume.extend(quote!(#projection::#future { .. } => false,));
            if !streaming {
                poll.extend(h3_fixed_selected(paths, context, queued, task, kind));
            }
        }
        if streaming {
            poll.extend(h3_stream_selected(paths, context, queued, task));
            resume.extend(quote! {
                #projection::#body { held: #held, .. } => {
                    *#held = false;
                    #entry.wake();
                    true
                },
            });
        }
    }
    let root_pointer = context.exec.fibers().iter().any(|(task, kind)| {
        kind.stream && task.route.entry.method != crate::app::route::Method::Head
    }).then(|| quote! {
        let #root = ::core::ptr::NonNull::from(unsafe { #value.as_mut().get_unchecked_mut() });
    });
    let (poll, resume) = if context.exec.queued().next().is_none() {
        (
            quote!(match *#selected.parts_mut().0.value().as_ref().get_ref() {}),
            quote!(match *#entry.value().as_ref().get_ref() {}),
        )
    } else {
        (
            quote! {
                let mut #value = #selected.parts_mut().0.value();
                #root_pointer
                match #value.project() { #poll }
            },
            quote!(match #entry.value().project() { #resume }),
        )
    };
    quote! {
        type Queued = #queued_type;
        type Quotas = #quota_type;
        fn poll_selected<#plane, #call, #scope, #turn,
            #observer, #rotation, #deadline, #bytes, #auth>(
            mut #selected: #core::o3::mem::Lease<
                #schedule::selected::State<#plane, 'd, Self::Queued, #target, #target>,
                #core::o3::mem::lease::Open,
            >,
            #cx: #task_ns::Context<#call, 'd>,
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
            #observer: #core::life::Mode<#connection, #h3::quic::wire::stream::Id>
                + #h3::manifold::server::failure::Sink<#connection>,
            #observer::Retention: #h3::quic::stream::release::Mode,
            #rotation: #h3::manifold::server::rotation::Policy<'d>,
            #deadline: #h3::manifold::server::deadline::state::State<'d>,
            #bytes: #h3::quic::stream::Retain<'d>,
            #auth: #h3::quic::runtime::mux::auth::Mode<
                'd, #id, Identity = #h3::quic::conn::id::Driver<'d>,
            >,
        { #poll }

        fn resume_selected(mut #entry: #native_entry) -> bool { #resume }
    }
}
fn h3_operation(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    cancel: bool,
) -> proc_macro2::TokenStream {
    use quote::quote;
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
        quote! {
            match #scope.entry(#task) {
                Some(#entry) => Self::resume_selected(#entry),
                None => false,
            }
        }
    };
    quote! {
        let #this = self.project().#f_core.project();
        let mut #scope = #this.#f_tasks.scope();
        #method
    }
}
