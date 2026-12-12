pub(super) mod h2;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::serve::{self, flat, handle},
    macros::tokens::local,
    runtime::paths::Path,
};

pub(super) struct Tasks {
    pub(super) drive: TokenStream,
    pub(super) resume: TokenStream,
    pub(super) cancel: TokenStream,
}

impl Tasks {
    /// Builds task operations in the selected native protocol.
    pub(super) fn build(
        context: &handle::Context<'_, '_, '_>,
        queued: &flat::Flat,
        h3: &Path,
        has_task: bool,
    ) -> Self {
        let names = &context.plan.spec.state_generics;
        let core = &context.paths.core;
        let [parent, task] = names.idents(["__parent", "__task"]);
        if !has_task {
            let ident = &context.exec.fiber;
            let never = names.ident("never");
            return Self {
                drive: quote! {
                    if let ::core::option::Option::Some(#parent) = #parent { #parent.wake(); }
                    #core::o3::mem::quota::Admission::Empty
                },
                resume: quote!(match #task { #ident::__Never(#never, _) => match *#never {} }),
                cancel: quote!(match #task { #ident::__Never(#never, _) => match #never {} }),
            };
        }

        let fiber = &context.paths.fiber;
        let [
            this,
            work,
            driver,
            tasks,
            item,
            conns,
            life,
            entry,
            held,
            id,
            lane,
        ] = names.idents([
            "this", "__work", "__driver", "__tasks", "__item", "__conns", "__life", "__entry",
            "__held", "__H3_ID", "__X",
        ]);
        let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
        let phase = &queued.name;
        let view = format_ident!("{}Projection", phase);
        let scope = quote! {
            let #this = self.project().#f_core.project();
            let mut #tasks = #this.#f_tasks.reborrow();
        };
        let mut poll = TokenStream::new();
        let mut bodies = TokenStream::new();
        for task in context.exec.queued() {
            let body = task.route.is_streaming().then(|| {
                let body = task.phase("Body");
                let key = flat::case(phase, &body);
                (body, key)
            });
            let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            let quota = quote!(#core::manifold::task::Quota::new(#quota));
            if matches!(task.route.mode, serve::Mode::Fiber { .. }) {
                let route = task.route();
                let future = task.phase("Future");
                let case = flat::case(phase, &future);
                let (action, tag) = match &body {
                    Some((_, key)) => {
                        (quote!(Stream<'d, #route, #lane, #id>), quote!(#key::Value,))
                    }
                    None => (quote!(Reply<'d, #route, #lane, #id>), TokenStream::new()),
                };
                poll.extend(quote! {
                    #view::#future { .. } => <Self as #h3::manifold::server::raw::#action>::poll(
                        unsafe { #item.project::<#case>() }, #driver, #tag #quota,
                        #conns, #life, #parent,
                    ),
                });
            }
            if let Some((body, key)) = body {
                bodies.extend(quote!( | #view::#body { held: #held, .. }));
                poll.extend(quote! {
                    #view::#body { .. } => <Self as #h3::manifold::server::raw::Body<'d, #lane, #id>>::poll(
                        unsafe { #item.project::<#key>() }, #driver, #quota,
                        #conns, #life, #parent,
                    ),
                });
            }
        }
        let schedule = quote!(#fiber::dope::core::executor::task::storage::fixed::schedule);
        let ready = quote!(#fiber::dope::core::driver::schedule::ready);
        let drive = quote! {
            #scope
            let mut #item = match #tasks.as_mut().select(#ready::task::owner::Scope::Any, #work) {
                #schedule::result::Selection::Idle => {
                    if let ::core::option::Option::Some(#parent) = #parent { #parent.wake(); }
                    return #core::o3::mem::quota::Admission::Empty;
                }
                #schedule::result::Selection::Yielded => {
                    if let ::core::option::Option::Some(#parent) = #parent { #parent.wake(); }
                    return #core::o3::mem::quota::Admission::Exhausted;
                }
                #schedule::result::Selection::Ready(#item) => #item,
            };
            #core::o3::mem::quota::Admission::Item(match #item.value().project() { #poll })
        };
        let stop = quote!(::core::ops::ControlFlow::Break(()));
        let next = quote!(::core::ops::ControlFlow::Continue(()));
        let resume = if bodies.is_empty() {
            stop.clone()
        } else {
            let fixed = (!context.exec.fibers().is_empty()).then(|| quote!(_ => #stop,));
            quote! {
                #scope
                let Some(mut #entry) = #tasks.entry(#task) else { return #stop };
                match #entry.value().project() {
                    #bodies => { *#held = false; #entry.wake(); #next }
                    #fixed
                }
            }
        };
        let quotas = if context.plan.quotas.is_empty() {
            quote!(&mut ())
        } else {
            quote!(#this.#f_quotas)
        };
        let cancel = quote! {
            #scope
            let Some(#entry) = #tasks.entry(&#task) else { return #stop };
            <Self::Queued as #core::manifold::task::Storage<'d>>::cancel(#entry, #quotas);
            #next
        };
        Self {
            drive,
            resume,
            cancel,
        }
    }
}
