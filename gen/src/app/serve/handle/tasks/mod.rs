pub(super) mod h2;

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
                h3_drive_body: match paths.h3() {
                    Some(_) => quote! {
                        if #n_build { #n_parent.wake(); }
                        #core::o3::mem::quota::Admission::Empty
                    },
                    None => TokenStream::new(),
                },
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
            Some(_) => Self::drive(paths, ctx, h3_tasks),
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
        let one = Self::operation(paths, ctx, h3_tasks, true);
        let resume = Self::operation(paths, ctx, h3_tasks, false);
        Self {
            h3_drive_body: drive,
            resume_body: resume,
            task_work_body: work,
            cancel_one_body: one,
        }
    }

    fn drive(
        paths: &Paths,
        context: &handle::Context<'_, '_, '_>,
        queued: &flat::Flat,
    ) -> TokenStream {
        let names = &context.plan.spec.state_generics;
        let core = &paths.core;
        let fiber = &paths.fiber;
        let h3 = &paths.h3;
        let id = names.ident("__H3_ID");
        let [
            this,
            build,
            parent,
            work,
            driver,
            tasks,
            item,
            conns,
            life,
            now,
        ] = names.locals([
            "this", "__build", "__parent", "__work", "__driver", "__tasks", "__item", "__conns",
            "__life", "__now",
        ]);
        let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
        let phase = &queued.name;
        let view = format_ident!("{}Projection", phase);
        let mut poll = TokenStream::new();
        for task in context.exec.queued() {
            let route = task.route();
            let streams = task.route.entry.method != route::Method::Head
                && (task.is_stream() || matches!(task.route.mode, serve::Mode::Stream { .. }));
            let body = task.phase("Body");
            let body_key = flat::case(phase, &body);
            let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            let quota = quote!(#core::manifold::task::Quota::new(#quota));
            if let serve::Mode::Fiber { fiber, .. } = &task.route.mode {
                let future = task.phase("Future");
                let case = flat::case(phase, &future);
                let (action, tag) = if streams {
                    (quote!(Stream<'d, #route, #id>), quote!(#body_key::Value,))
                } else {
                    let stream = fiber.stream;
                    (quote!(Reply<'d, #route, #stream, #id>), TokenStream::new())
                };
                poll.extend(quote! {
                    #view::#future { .. } => <Self as #h3::manifold::server::raw::#action>::poll(
                        unsafe { #item.project::<#case>() }, #driver, #tag #quota,
                        #conns, #life, #build, #parent, #now,
                    ),
                });
            }
            if streams {
                poll.extend(quote! {
                    #view::#body { .. } => <Self as #h3::manifold::server::raw::Body<'d, #id>>::poll(
                        unsafe { #item.project::<#body_key>() }, #driver, #quota,
                        #conns, #life, #build, #parent, #now,
                    ),
                });
            }
        }
        let schedule = quote!(#fiber::dope::core::executor::task::storage::fixed::schedule);
        let ready = quote!(#fiber::dope::core::driver::schedule::ready);
        quote! {
            let #this = self.project().#f_core.project();
            let #now = #driver.driver_ref().clock().now();
            let mut #tasks = #this.#f_tasks.scope();
            let mut #item = match #tasks.as_mut().select(#ready::task::owner::Scope::Any, #work) {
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
            #core::o3::mem::quota::Admission::Item(match #item.value().project() { #poll })
        }
    }

    fn operation(
        paths: &Paths,
        context: &handle::Context<'_, '_, '_>,
        queued: &flat::Flat,
        cancel: bool,
    ) -> TokenStream {
        let names = &context.plan.spec.state_generics;
        let core = &paths.core;
        let [this, task, scope, entry] = names.locals(["this", "__task", "__scope", "__entry"]);
        let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
        let quotas = if !context.plan.quotas.is_empty() {
            quote!(#this.#f_quotas)
        } else {
            quote!(&mut ())
        };
        let method = if cancel {
            quote! {
                if let Some(#entry) = #scope.entry(&#task) {
                    <Self::Queued as #core::manifold::task::Storage<'d>>::cancel(#entry, #quotas);
                    ::core::ops::ControlFlow::Continue(())
                } else {
                    ::core::ops::ControlFlow::Break(())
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
}
