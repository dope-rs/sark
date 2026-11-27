use crate::{
    app::serve::{flat, handle},
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) struct Tasks {
    pub(super) h2_drive_body: proc_macro2::TokenStream,
    pub(super) h3_drive_body: proc_macro2::TokenStream,
    pub(super) h2_consume_body: proc_macro2::TokenStream,
    pub(super) h2_resume_body: proc_macro2::TokenStream,
    pub(super) h2_cancel_body: proc_macro2::TokenStream,
    pub(super) consume_body: proc_macro2::TokenStream,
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
        queued: &flat::Flat,
    ) -> Self {
        let [f_core, f_tasks] = ["core", "tasks"].map(local);
        let symbols = &ctx.plan.spec.state_generics;
        let n_scope = symbols.local("__scope");
        let [n_task, n_tasks] = symbols.locals(["__task", "__tasks"]);
        let [v_never, v_this] = symbols.locals(["never", "this"]);
        let [n_build, n_parent] = symbols.locals(["__build", "__parent"]);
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
            let h2_absent = quote! {
                match #n_task.task() {
                    #ident::__Never(#v_never, _) => match *#v_never {},
                }
            };
            return Self {
                h2_drive_body: quote!(#ns_core::manifold::server::drain::Progress::default()),
                h3_drive_body: quote! {
                    if #n_build { #n_parent.wake(); }
                    #ns_fiber::o3::mem::quota::Admission::Empty
                },
                h2_consume_body: h2_absent.clone(),
                h2_resume_body: h2_absent.clone(),
                h2_cancel_body: h2_absent,
                consume_body: absent.clone(),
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
        let f_quotas = local("quotas");
        let h2_drive_body = match paths.h2() {
            Some(_) => drive(paths, ctx, false),
            None => proc_macro2::TokenStream::new(),
        };
        let h3_drive_body = match paths.h3() {
            Some(_) => drive(paths, ctx, true),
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
                    true
                }
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Wake::Idle => false,
            }
        };
        let n_entry = symbols.local("__entry");
        let remove = flat::remove(
            ctx.plan.spec,
            ctx.exec,
            true,
            &n_entry,
            quote!(#v_this.#f_quotas),
            quote!(#n_entry.discard();),
        );
        let one = quote! {
            let mut #v_this = self.project().#f_core.project();
            let mut #n_tasks = #v_this.#f_tasks.as_mut().scope();
            if let Some(mut #n_entry) = #n_tasks.entry(&#n_task) { #remove }
        };
        let target = symbols.local("__target");
        let remove_h2 = flat::remove(
            ctx.plan.spec, ctx.exec, true, &n_entry, quote!(#v_this.#f_quotas),
            quote!(let #target = #n_entry.discard();),
        );
        let entry_h2 = initialized_entry(paths, ctx, &n_entry);
        let h2_cancel_body = quote! {
            let mut #v_this = self.project().#f_core.project();
            let mut #n_tasks = #v_this.#f_tasks.as_mut().scope();
            #entry_h2
            #remove_h2
            ::core::mem::drop(#n_task);
            #target.unreported()
        };
        let resumption = resume(paths, ctx, false);
        let emission = consume(paths, ctx, queued, false);
        Self {
            h2_drive_body,
            h3_drive_body,
            h2_consume_body: consume(paths, ctx, queued, true),
            h2_resume_body: resume(paths, ctx, true),
            h2_cancel_body,
            consume_body: emission,
            resume_body: resumption,
            task_work_body: work,
            try_wake_body: probe,
            cancel_one_body: one,
        }
    }
}

fn initialized_entry(
    paths: &Paths, context: &handle::Context<'_, '_, '_>, entry: &syn::Ident,
) -> proc_macro2::TokenStream {
    let core = &paths.core;
    let [tasks, task] = context.plan.spec.state_generics.locals(["__tasks", "__task"]);
    quote::quote! {
        let mut #entry = unsafe {
            #core::o3::depot::raw::Proof::<_, #core::o3::depot::index::Initialized<()>>::new(
                (#tasks.as_mut(), #task.task().index),
            )
        }.into();
    }
}

fn drive(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: bool,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let [this, tasks, scope, work, driver, native, selected, target, cx,
        permit, admission, receipt, task, output, id, requeue, ready, child,
        held, item, life, build, parent, now, flow, done, progress, entry, binding] = names.locals([
            "this", "__tasks", "__scope", "__work", "__driver", "__native",
            "__selected", "__target", "__cx", "__permit", "__admission",
            "__receipt", "__task", "__output", "__id", "__requeue", "__ready",
            "__child", "__held", "__item", "__life", "__build", "__parent",
            "__now", "__flow", "__done", "__progress", "__entry", "__binding",
        ]);
    let h3_path = &paths.h3;
    let h3_id = names.ident("__H3_ID");
    let service = names.ident("__Service");
    let [observer, lifetime, deadline, buffer] = names.idents([
        "__Observer", "__Lifetime", "__Deadline", "__Buffer",
    ]);
    let deadline_state = quote!(<#deadline as #h3_path::manifold::server::deadline::Policy<'d>>::State);
    let application = if h3 {
        quote!(#h3_path::manifold::server::Application)
    } else {
        let h2_path = &paths.h2;
        quote!(#h2_path::server::task::Application)
    };
    let owner = quote!(#fiber::dope::core::driver::schedule::ready::task::owner);
    let step = quote!(#fiber::dope::core::driver::schedule::app::step);
    let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
    let phase = flat::name(context.plan.spec, true);
    let projection = quote::format_ident!("{}Projection", phase);
    let fixed = quote::format_ident!("__{}Fixed", context.plan.spec.name);
    let pending_effect = if h3 {
        quote! {
            #core::life::Mode::observe(
                #life,
                #core::life::Event::TaskPollPending(
                    #core::life::exchange::Id::new(#target.connection(), #target.stream()),
                ),
            );
            if #build { #parent.wake(); }
            let #ready = #requeue || #application::wake(self.as_mut(), #scope);
            #receipt.settle(if #build || #ready { #step::Flow::Batch } else { #step::Flow::Yield })
        }
    } else {
        quote! {
            #native.pending(#target);
            let #ready = #requeue || #application::has_work(self.as_ref(), #scope);
            #receipt.settle(if #ready { #step::Flow::Batch } else { #step::Flow::Yield })
        }
    };
    let pending = quote! {
        let mut #entry = if #requeue {
            #selected.into_parts().0.enqueue()
        } else {
            #selected.into_parts().0.idle()
        };
        let #target = *#entry.target();
        ::core::mem::drop(#entry);
        #pending_effect
    };
    let idle = if h3 { quote! {
        let mut #entry = #selected.into_parts().0.idle();
        let #target = *#entry.target();
        ::core::mem::drop(#entry);
    }} else { quote! {
        let mut #entry = #selected.into_parts().0.idle();
    }};
    let binding = if h3 { proc_macro2::TokenStream::new() } else { quote! {
        let #binding = #native.entry(*#selected.parts_mut().0.target());
    }};
    let finish = quote! {
        #binding
        let #target = #selected.into_parts().0.discard();
    };
    let binding = names.local("__binding");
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
            let route = route.route();
            let call = if h3 {
                quote! {
                    #h3_path::manifold::server::task::respond_fixed::<
                        #route, _, _, Self, #observer, #lifetime, #deadline_state, #buffer, #h3_id,
                    >(#native, #life, #target, #now, #id, #output)
                }
            } else {
                quote!(match #binding {
                    Some(#binding) => {
                        #binding.discard();
                        #native.complete(#target, #id, #fixed::#variant(#output))
                    }
                    None => { ::core::mem::drop(#output); Ok(()) }
                })
            };
            let published = publish(paths, context, h3, call, quote!(drop(#output);));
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
                            #published
                        }
                    }
                }
            });
            continue;
        }
        let head = route.phase("Head");
        let body = route.phase("Body");
        let end = flat::end(*route);
        let head_call = if h3 {
            quote! {
                #h3_path::manifold::server::task::respond_head::<
                    Self, #observer, #lifetime, #deadline_state, #buffer, #h3_id,
                >(
                    #native, self.as_mut(), #life, #target, #now,
                )
            }
        } else {
            quote!({
                let #output = #native.head(#entry.target());
                ::core::mem::drop(#entry);
                #output
            })
        };
        let head_published = publish(paths, context, h3, head_call, proc_macro2::TokenStream::new());
        let end_call = if h3 {
            quote! {
                #h3_path::manifold::server::task::respond_end::<
                    Self, #observer, #lifetime, #deadline_state, #buffer, #h3_id,
                >(
                    #native, self.as_mut(), #life, #target, #now,
                )
            }
        } else {
            quote!(match #binding {
                Some(#binding) => { #binding.discard(); #native.end(#target) }
                None => Ok(()),
            })
        };
        let end_published = publish(paths, context, h3, end_call, proc_macro2::TokenStream::new());
        let chunk_published = if h3 {
            let complete = publish(paths, context, true, quote! {
                #h3_path::manifold::server::task::respond_chunk::<
                    Self, #observer, #lifetime, #deadline_state, #buffer, #h3_id,
                >(#native, self.as_mut(), #life, #target, #now, #item)
            }, quote!(drop(#item);));
            let failed = publish(paths, context, true, quote! {
                #h3_path::manifold::server::task::respond_failed::<
                    Self, #observer, #lifetime, #deadline_state, #buffer, #h3_id,
                >(#native, self.as_mut(), #life, #target, #now)
            }, proc_macro2::TokenStream::new());
            quote! {
                match #item {
                    Ok(#item) => { #complete }
                    Err(#output) => {
                        #h3_path::manifold::server::failure::Sink::failure(
                            #life,
                            #h3_path::manifold::server::failure::Event::Response {
                                conn: #target.connection(),
                                stream: #target.stream(),
                                error: &#output,
                            },
                        );
                        ::core::mem::drop(#output);
                        #failed
                    }
                }
            }
        } else {
            let call = quote!({
                let #target = *#entry.target();
                ::core::mem::drop(#entry);
                #native.chunk(#target, #item)
            });
            publish(paths, context, false, call, proc_macro2::TokenStream::new())
        };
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
                    #head_published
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
                        #chunk_published
                    }
                    ::core::task::Poll::Ready(None) => {
                        #finish
                        #credit
                        #end_published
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
                        #end_published
                    }
                }
            });
        }
    }
    let idle = if h3 {
        quote! {
            if #build { #parent.wake(); }
            return #fiber::o3::mem::quota::Admission::Empty;
        }
    } else {
        quote!(break)
    };
    let exhausted = if h3 {
        quote! {
            if #build { #parent.wake(); }
            return #fiber::o3::mem::quota::Admission::Exhausted;
        }
    } else {
        quote! {
            #progress.exhaust();
            break;
        }
    };
    let poll = quote! {
        let mut #this = self.as_mut().project().#f_core.project();
        let mut #tasks = #this.#f_tasks.as_mut().scope();
        let #ready = match #tasks.as_mut().select(#scope, #work) {
            #fiber::dope_fiber::task::storage::fixed::schedule::result::Selection::Idle => { #idle }
            #fiber::dope_fiber::task::storage::fixed::schedule::result::Selection::Yielded => { #exhausted }
            #fiber::dope_fiber::task::storage::fixed::schedule::result::Selection::Ready(#ready) => #ready,
        };
        let (mut #selected, #cx, #permit) = #ready.into_parts(#driver);
        let mut #task = #selected.parts_mut().0.value();
        match #task.as_mut().project() { #(#arms,)* }
    };
    if h3 {
        quote! {
            use #h3_path::quic::runtime::mux::app::{Set as _, Selected as _};
            let #now = #driver.driver_ref().clock().now();
            let #scope = #owner::Scope::Any;
            #fiber::o3::mem::quota::Admission::Item({ #poll })
        }
    } else {
        quote! {
            let #scope = #native.scope();
            let mut #done = false;
            let mut #progress = #core::manifold::server::drain::Progress::default();
            loop {
                let #flow = { #poll };
                #progress.record();
                match #flow {
                    #step::Flow::Batch => {}
                    #step::Flow::Yield => break,
                }
            }
            if #done { #native.pump::<#service>(self, #work); }
            #progress
        }
    }
}

fn publish(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: bool,
    call: proc_macro2::TokenStream,
    discard: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let fiber = &paths.fiber;
    let h3_path = &paths.h3;
    let [native, scope, ready, receipt, build, parent, done, result, error,
        conns, target, selected, flow] = names.locals([
        "__native", "__scope", "__ready", "__receipt", "__build", "__parent",
        "__done", "__result", "__error", "__conns", "__target", "__native_selected", "__flow",
    ]);
    let application = if h3 {
        quote!(#h3_path::manifold::server::Application)
    } else {
        let h2_path = &paths.h2;
        quote!(#h2_path::server::task::Application)
    };
    let step = quote!(#fiber::dope::core::driver::schedule::app::step);
    let settle = quote! {
        let #ready = #application::has_work(self.as_ref(), #scope);
    };
    if h3 {
        let failed = quote! {
            #settle
            let #flow = #receipt.settle(
                if #build || #ready { #step::Flow::Batch } else { #step::Flow::Yield },
            );
            #discard
            return #fiber::o3::mem::quota::Admission::Item(#flow);
        };
        quote! {
            if #build { #parent.wake(); }
            let mut #selected = match #conns.try_select(#target.connection()) {
                Ok(#selected) => #selected,
                Err(#error) => {
                    match #error.discard() {
                        #h3_path::quic::errors::Access::Closed
                        | #h3_path::quic::errors::Access::InvalidHandle => {}
                    }
                    #failed
                }
            };
            let Some(#native) = #selected.app() else { #failed };
            #call;
            #selected.finish();
            #settle
            #receipt.settle(if #build || #ready { #step::Flow::Batch } else { #step::Flow::Yield })
        }
    } else {
        quote! {
            let #result = #call;
            #done = true;
            match #result {
                Ok(()) => {
                    #settle
                    #receipt.settle(if #ready { #step::Flow::Batch } else { #step::Flow::Yield })
                }
                Err(#error) => {
                    #native.reset(self.as_mut(), #error);
                    #receipt.settle(#step::Flow::Yield)
                }
            }
        }
    }
}

pub(super) fn consume(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    h2: bool,
) -> proc_macro2::TokenStream {
    if !context.exec.fibers().iter().any(|(_, fiber)| fiber.stream) {
        let core = &paths.core;
        return quote::quote!(#core::manifold::task::response::Access::Absent);
    }
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let [this, tasks, task, native, ready, parent, output, id, held, done, stream,
        selected, tag, storage, held_storage] =
        names.locals(["this", "__tasks", "__task", "__destination", "__admitted",
            "__parent", "__output", "__id", "__held", "__done", "__stream",
            "__selected", "__tag", "__storage", "__held_storage"]);
    let f_core = local("core");
    let f_tasks = local("tasks");
    let phase = flat::name(context.plan.spec, true);
    let projection = quote::format_ident!("{}Projection", phase);
    let layout = flat::body_layout(context.plan.spec);
    let ty = &queued.ty;
    let state = context.plan.spec.state.ty();
    let fixed_futures = context.exec.fibers().iter().filter_map(|(task, fiber)| {
        if fiber.stream { return None; }
        let future = task.phase("Future");
        Some(quote::quote! {
            #projection::#future { .. } =>
                #core::manifold::task::response::Access::Absent,
        })
    });
    let streams = context.exec.fibers().iter().filter(|(_, fiber)| fiber.stream);
    let active = streams.clone().next().map(|_| quote::quote! {
        _ => #core::manifold::task::response::Access::Active,
    });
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
                if !*#held {
                    return #core::manifold::task::response::Access::Active;
                }
                let #id = *#id;
                let #held = *#held;
                let #output = unsafe { ::core::ptr::read(#output) };
                let #selected = #parent.cast::<#layout<#stream_type>>();
                let #layout {
                    tag: #tag, stream: #storage, held: #held_storage,
                } = unsafe { &mut *#selected.as_ptr() };
                let (#done, #stream) =
                    #native.consume::<#route, _, _>(
                        #id, #output,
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
    let entry = if h2 { initialized_entry(paths, context, &ready) } else { quote::quote! {
        let Some(mut #ready) = #tasks.entry(#task) else {
            return #core::manifold::task::response::Access::Absent;
        };
    }};
    quote::quote! {
        let mut #this = self.project().#f_core.project();
        let mut #tasks = #this.#f_tasks.as_mut().scope();
        #entry
        let mut #ready = #ready.value();
        let #parent: ::core::ptr::NonNull<#ty> =
            ::core::ptr::NonNull::from(unsafe { #ready.as_mut().get_unchecked_mut() });
        match #ready.as_mut().project() {
            #(#fixed_futures)*
            #(#arms,)*
            #active
        }
    }
}

fn resume(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: bool,
) -> proc_macro2::TokenStream {
    if !context.exec.fibers().iter().any(|(_, fiber)| fiber.stream) {
        let core = &paths.core;
        return quote::quote!(#core::manifold::task::response::Access::Absent);
    }
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let [this, tasks, task, entry, held] =
        names.locals(["this", "__tasks", "__task", "__entry", "__held"]);
    let [f_core, f_tasks] = ["core", "tasks"].map(local);
    let phase = flat::name(context.plan.spec, true);
    let projection = quote::format_ident!("{}Projection", phase);
    let mut arms = Vec::new();
    let mut ends = Vec::new();
    for (task, fiber) in context.exec.fibers() {
        let future = task.phase("Future");
        let status = if fiber.stream { quote::quote!(Active) } else { quote::quote!(Absent) };
        arms.push(quote::quote! {
            #projection::#future { .. } =>
                return #core::manifold::task::response::Access::#status,
        });
        if !fiber.stream { continue; }
        let head = task.phase("Head");
        let body = task.phase("Body");
        let end = flat::end(*task);
        arms.push(quote::quote! {
            #projection::#head { held: #held, .. }
            | #projection::#body { held: #held, .. } => {
                if !*#held { return #core::manifold::task::response::Access::Active; }
                *#held = false;
            }
        });
        if !ends.contains(&end) {
            arms.push(quote::quote! {
                #projection::#end { held: #held } => {
                    if !*#held { return #core::manifold::task::response::Access::Active; }
                    *#held = false;
                }
            });
            ends.push(end);
        }
    }
    let selected = if h2 { initialized_entry(paths, context, &entry) } else { quote::quote! {
        let Some(mut #entry) = #tasks.entry(#task) else {
            return #core::manifold::task::response::Access::Absent;
        };
    }};
    quote::quote! {
        let mut #this = self.project().#f_core.project();
        let mut #tasks = #this.#f_tasks.as_mut().scope();
        #selected
        match #entry.value().project() { #(#arms)* }
        #entry.wake();
        #core::manifold::task::response::Access::Ready(())
    }
}
