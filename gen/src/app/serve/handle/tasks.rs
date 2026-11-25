use crate::{
    app::serve::{flat, handle},
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) struct Tasks {
    pub(super) drive_body: proc_macro2::TokenStream,
    pub(super) consume_body: proc_macro2::TokenStream,
    pub(super) resume_body: proc_macro2::TokenStream,
    pub(super) task_work_body: proc_macro2::TokenStream,
    pub(super) try_wake_body: proc_macro2::TokenStream,
    pub(super) cancel_one_body: proc_macro2::TokenStream,
}

impl Tasks {
    /// Builds only protocol-neutral task operations. No H1 plan is accepted,
    /// so the task-only call graph cannot construct or render H1 machinery.
    pub(super) fn build(
        paths: &Paths,
        ctx: &handle::Context<'_, '_, '_>,
        queued: &flat::Flat,
    ) -> Self {
        let [f_core, f_tasks] = ["core", "tasks"].map(local);
        let symbols = &ctx.plan.spec.state_generics;
        let n_ready = symbols.local("__admitted");
        let n_scope = symbols.local("__scope");
        let [n_task, n_tasks] = symbols.locals(["__task", "__tasks"]);
        let [v_never, v_this] = symbols.locals(["never", "this"]);
        use quote::quote;

        let ns_core = &paths.core;
        let ns_fiber = &paths.fiber;

        let ident = &ctx.exec.fiber;
        let fibers = ctx.exec.fibers();
        if fibers.is_empty() {
            let absent = quote! {
                match #n_task {
                    #ident::__Never(#v_never, _) => match *#v_never {},
                }
            };
            return Self {
                drive_body: quote!(#ns_core::manifold::task::app::Turn::Idle),
                consume_body: absent.clone(),
                resume_body: absent,
                task_work_body: quote!(false),
                try_wake_body: quote!(#ns_core::manifold::task::app::Wake::Idle),
                cancel_one_body: quote! {
                    match #n_task {
                        #ident::__Never(#v_never, _) => match #v_never {},
                    }
                },
            };
        }
        let f_quotas = local("quotas");
        let drive = drive(paths, ctx);
        let work = quote!(match self
            .project_ref()
            .#f_core
            .project_ref()
            .#f_tasks
            .as_pin_ref()
            .owners()
            .readiness(#n_scope)
        {
            #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Wake::Ready
            | #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Wake::Pending => true,
            #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Wake::Idle => false,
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
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Wake::Ready
                | #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Wake::Pending => {
                    #ns_core::manifold::task::app::Wake::Ready
                }
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Wake::Idle => {
                    #ns_core::manifold::task::app::Wake::Idle
                }
            }
        };
        let n_entry = symbols.local("__entry");
        let remove = flat::remove(
            ctx.plan.spec,
            ctx.exec,
            true,
            &n_entry,
            quote!(#v_this.#f_quotas),
        );
        let one = quote! {
            let mut #v_this = self.project().#f_core.project();
            let mut #n_tasks = #v_this.#f_tasks.as_mut().scope();
            if let Ok(mut #n_entry) = #n_tasks.entry(#n_task) { #remove }
        };
        let access = |result: proc_macro2::TokenStream| {
            quote! {
                match #result {
                    Ok(#n_ready) => #ns_core::manifold::task::response::Access::Ready(#n_ready),
                    Err(#ns_fiber::dope_fiber::task::storage::fixed::schedule::result::Error::Active) =>
                        #ns_core::manifold::task::response::Access::Active,
                    Err(#ns_fiber::dope_fiber::task::storage::fixed::schedule::result::Error::Absent) =>
                        #ns_core::manifold::task::response::Access::Absent,
                }
            }
        };
        let resumption = access(
            quote!(self.project().#f_core.project().#f_tasks.as_mut().scope().resume(#n_task)),
        );
        let emission = consume(paths, ctx, queued);
        Self {
            drive_body: drive,
            consume_body: emission,
            resume_body: resumption,
            task_work_body: work,
            try_wake_body: probe,
            cancel_one_body: one,
        }
    }
}

fn drive(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let [this, tasks, scope, work, driver, handoff, selected, target, cx,
        permit, admission, receipt, task, output, id, requeue, ready, child,
        held, item] = names.locals([
            "this", "__tasks", "__scope", "__work", "__driver", "__handoff",
            "__selected", "__target", "__cx", "__permit", "__admission",
            "__receipt", "__task", "__output", "__id", "__requeue", "__ready",
            "__child", "__held", "__item",
        ]);
    let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
    let phase = flat::name(context.plan.spec, true);
    let projection = quote::format_ident!("{}Projection", phase);
    let fixed = quote::format_ident!("__{}Fixed", context.plan.spec.name);
    let handoff_type = names.ident("__H");
    let handoff_call = quote! {
        <#handoff_type as #core::manifold::task::app::Handoff<'d, Self::Target, Self::Fixed>>
    };
    let pending = quote! {
        #selected.into_parts().0.commit(if #requeue {
            #fiber::dope_fiber::task::storage::fixed::schedule::queue::Disposition::Ready
        } else {
            #fiber::dope_fiber::task::storage::fixed::schedule::queue::Disposition::Idle
        });
        #handoff_call::pending(#handoff, #target);
        if #requeue {
            #core::manifold::task::app::Turn::PendingReady(#receipt)
        } else {
            #core::manifold::task::app::Turn::Pending(#receipt)
        }
    };
    let idle = quote! {
        #selected.into_parts().0.commit(
            #fiber::dope_fiber::task::storage::fixed::schedule::queue::Disposition::Idle,
        );
    };
    let finish = quote! {
        #selected.into_parts().0.commit(
            #fiber::dope_fiber::task::storage::fixed::schedule::queue::Disposition::Complete,
        );
    };
    let take_requeue = quote!(let #requeue = #cx.as_ref().get_ref().take_requeue(););
    let mut arms = Vec::new();
    let mut ends = Vec::new();
    for (route, kind) in context.exec.fibers() {
        let future = route.phase("Future");
        let credit = kind.quota.map(|index| quote!(#this.#f_quotas[#index] += 1;));
        let polled = quote! {
            unsafe { #fiber::dope_fiber::context::raw::Live::new(#child) }
                .admitted(#admission)
        };
        if !kind.stream {
            let variant = route.variant();
            arms.push(quote! {
                #projection::#future { future: #child, id: #id } => {
                    let #id = *#id;
                    let (#output, #requeue, #receipt) = {
                        let mut #cx = ::core::pin::pin!(#cx);
                        let (#admission, #receipt) = #cx.as_mut().admitted(#permit);
                        let #output = #polled;
                        #take_requeue
                        (#output, #requeue, #receipt)
                    };
                    match #output {
                        ::core::task::Poll::Pending => { #pending }
                        ::core::task::Poll::Ready(#output) => {
                            #finish
                            #credit
                            #core::manifold::task::app::Turn::Ready(
                                #handoff_call::complete(
                                    #handoff, #target, #id, #fixed::#variant(#output),
                                ),
                                #receipt,
                            )
                        }
                    }
                }
            });
            continue;
        }
        let head = route.phase("Head");
        let body = route.phase("Body");
        let end = flat::end(*route);
        arms.push(quote! {
            #projection::#future { future: #child, id: #id } => {
                let #id = *#id;
                let (#ready, #requeue, #receipt) = {
                    let mut #cx = ::core::pin::pin!(#cx);
                    let (#admission, #receipt) = #cx.as_mut().admitted(#permit);
                    let #ready = match #polled {
                        ::core::task::Poll::Pending => false,
                        ::core::task::Poll::Ready(#output) => {
                            #task.set(#phase::#head {
                                completed: #output, id: #id, held: true,
                            });
                            true
                        }
                    };
                    #take_requeue
                    (#ready, #requeue, #receipt)
                };
                if #ready {
                    #idle
                    #core::manifold::task::app::Turn::Ready(
                        #handoff_call::head(#handoff, #target),
                        #receipt,
                    )
                } else { #pending }
            }
            #projection::#head { .. } => {
                let (#requeue, #receipt) = {
                    let mut #cx = ::core::pin::pin!(#cx);
                    let (#admission, #receipt) = #cx.as_mut().admitted(#permit);
                    drop(#admission);
                    #take_requeue
                    (#requeue, #receipt)
                };
                #pending
            }
            #projection::#body { stream: #child, held: #held } => {
                let (#output, #requeue, #receipt) = {
                    let mut #cx = ::core::pin::pin!(#cx);
                    let (#admission, #receipt) = #cx.as_mut().admitted(#permit);
                    let #output = if *#held {
                        drop(#admission);
                        ::core::task::Poll::Pending
                    } else {
                        match unsafe {
                            #fiber::dope_fiber::context::raw::Live::new(#child)
                        }.admitted_next(#admission) {
                            ::core::task::Poll::Pending => ::core::task::Poll::Pending,
                            ::core::task::Poll::Ready(Some(#item)) => {
                                *#held = true;
                                ::core::task::Poll::Ready(Some(
                                    ::core::convert::TryInto::try_into(#item),
                                ))
                            }
                            ::core::task::Poll::Ready(None) => ::core::task::Poll::Ready(None),
                        }
                    };
                    #take_requeue
                    (#output, #requeue, #receipt)
                };
                match #output {
                    ::core::task::Poll::Pending => { #pending }
                    ::core::task::Poll::Ready(Some(#item)) => {
                        #idle
                        #core::manifold::task::app::Turn::Ready(
                            #handoff_call::chunk(#handoff, #target, #item),
                            #receipt,
                        )
                    }
                    ::core::task::Poll::Ready(None) => {
                        #finish
                        #credit
                        #core::manifold::task::app::Turn::Ready(
                            #handoff_call::end(#handoff, #target),
                            #receipt,
                        )
                    }
                }
            }
        });
        if !ends.contains(&end) {
            ends.push(end.clone());
            arms.push(quote! {
                #projection::#end { held: #held } => {
                    let #held = *#held;
                    let (#requeue, #receipt) = {
                        let mut #cx = ::core::pin::pin!(#cx);
                        let (#admission, #receipt) = #cx.as_mut().admitted(#permit);
                        drop(#admission);
                        #take_requeue
                        (#requeue, #receipt)
                    };
                    if #held { #pending } else {
                        #finish
                        #credit
                        #core::manifold::task::app::Turn::Ready(
                            #handoff_call::end(#handoff, #target),
                            #receipt,
                        )
                    }
                }
            });
        }
    }
    quote! {
        let mut #this = self.project().#f_core.project();
        let mut #tasks = #this.#f_tasks.as_mut().scope();
        let #ready = match #tasks.as_mut().select(#scope, #work) {
            #fiber::dope_fiber::task::storage::fixed::schedule::result::Selection::Idle =>
                return #core::manifold::task::app::Turn::Idle,
            #fiber::dope_fiber::task::storage::fixed::schedule::result::Selection::Yielded =>
                return #core::manifold::task::app::Turn::Deferred,
            #fiber::dope_fiber::task::storage::fixed::schedule::result::Selection::Ready(#ready) =>
                #ready,
        };
        let (mut #selected, #target, #cx, #permit) = #ready.into_parts(#driver);
        let (mut #task, _) = #selected.parts_mut().0.value();
        match #task.as_mut().project() {
            #(#arms,)*
        }
    }
}

pub(super) fn consume(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
) -> proc_macro2::TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let [this, tasks, task, native, ready, parent, output, id, held, done, stream,
        selected, tag, storage, held_storage] =
        names.locals(["this", "__tasks", "__task", "__emit", "__admitted",
            "__parent", "__output", "__id", "__held", "__done", "__stream",
            "__selected", "__tag", "__storage", "__held_storage"]);
    let f_core = local("core");
    let f_tasks = local("tasks");
    let phase = flat::name(context.plan.spec, true);
    let projection = quote::format_ident!("{}Projection", phase);
    let layout = flat::body_layout(context.plan.spec);
    let ty = &queued.ty;
    let state = context.plan.spec.state.ty();
    let streams = context.exec.fibers().iter().filter(|(_, fiber)| fiber.stream);
    let arms = streams.zip(&queued.body_tags).map(|((task, _), body_tag)| {
        let route = task.route();
        let body_tag = proc_macro2::Literal::usize_unsuffixed(*body_tag);
        let head = task.phase("Head");
        let end = flat::end(*task);
        let stream_type = quote::quote! {
            <<#route as #fiber::manifold::runtime::TaskRoute<'d, #state>>::Output
                as #http::payload::response::dispatch::Response<'d, 'd, #route>>::Stream
        };
        quote::quote! {
            #projection::#head { completed: #output, id: #id, held: #held } => {
                let #id = *#id;
                let #held = *#held;
                let #output = unsafe { ::core::ptr::read(#output) };
                let #selected = #parent.cast::<#layout<#stream_type>>();
                let #layout {
                    tag: #tag, stream: #storage, held: #held_storage,
                } = unsafe { &mut *#selected.as_ptr() };
                let (#done, #stream) =
                    #core::manifold::task::response::Destination::consume::<#route, _, _>(
                        #native, #id, #output,
                        #http::o3::mem::slot::Vacant::new(#storage),
                    );
                match #stream {
                    Some(#stream) => {
                        ::core::mem::forget(#stream.into_uninit());
                        #held_storage.write(#held);
                        *#tag = #body_tag;
                    }
                    None => unsafe {
                        ::core::ptr::write(#parent.as_ptr(), #phase::#end { held: #held });
                    },
                }
                #core::manifold::task::response::Access::Ready(#done)
            }
        }
    });
    quote::quote! {
        let mut #this = self.project().#f_core.project();
        let mut #tasks = #this.#f_tasks.as_mut().scope();
        match #tasks.get_mut(#task) {
            Ok(mut #ready) => {
                let #parent: ::core::ptr::NonNull<#ty> =
                    ::core::ptr::NonNull::from(unsafe { #ready.as_mut().get_unchecked_mut() });
                match #ready.as_mut().project() {
                    #(#arms,)*
                    _ => #core::manifold::task::response::Access::Active,
                }
            }
            Err(#fiber::dope_fiber::task::storage::fixed::schedule::result::Error::Active) =>
                #core::manifold::task::response::Access::Active,
            Err(#fiber::dope_fiber::task::storage::fixed::schedule::result::Error::Absent) =>
                #core::manifold::task::response::Access::Absent,
        }
    }
}
