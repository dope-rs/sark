pub(super) mod h2;

use proc_macro2::TokenStream;
use quote::quote;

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

enum Call {
    Future(TokenStream),
    Head(TokenStream),
    Body(TokenStream),
}

fn poll(
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    calls: Vec<Call>,
) -> TokenStream {
    let paths = context.paths;
    let core = &paths.core;
    let names = &context.plan.spec.state_generics;
    let [item, driver, state, cx, permit, arm, outcome, requeue] = names.idents([
        "__item",
        "__driver",
        "__selected",
        "__cx",
        "__permit",
        "__arm",
        "__outcome",
        "__requeue",
    ]);
    let mut arms = Vec::with_capacity(calls.len());
    for call in calls {
        let (step, finish) = match call {
            Call::Future(done) => (
                quote!(let #outcome = #cx.admitted(#permit).invoke(#arm);),
                done,
            ),
            Call::Body(done) => (
                quote!(let #outcome = #core::manifold::task::Chunked::poll(#arm, #cx.admitted(#permit));),
                done,
            ),
            Call::Head(done) => (TokenStream::new(), done),
        };
        arms.push(quote! {
            #step
            let #requeue = #cx.into_requeue();
            #finish
        });
    }
    let value = quote!(#state.parts_mut().0.value());
    let select = flat::select(paths, &queued.name, value, &arm, &arms);
    quote! {{
        let (mut #state, mut #cx, #permit) = #item.into_parts(#driver);
        #select
    }}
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
            state,
            id,
            lane,
        ] = names.idents([
            "this",
            "__work",
            "__driver",
            "__tasks",
            "__item",
            "__conns",
            "__life",
            "__entry",
            "__selected",
            "__H3_ID",
            "__X",
        ]);
        let [outcome, requeue] = names.idents(["__outcome", "__requeue"]);
        let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
        let phase = &queued.name;
        let scope = quote! {
            let #this = self.project().#f_core.project();
            let mut #tasks = #this.#f_tasks.reborrow();
        };
        let mut calls = Vec::new();
        let mut bodies = false;
        for task in context.exec.queued() {
            let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            let quota = quote!(#core::manifold::task::Quota::new(#quota));
            let body = task.route.is_streaming();
            if matches!(task.route.mode, serve::Mode::Fiber { .. }) {
                let route = task.route();
                let tagged;
                let (action, delivery) = if body {
                    let key = flat::case(phase, &task.phase("Body"));
                    tagged = quote!((#key::Value, #quota));
                    (quote!(Stream), &tagged)
                } else {
                    (quote!(Reply), &quota)
                };
                calls.push(Call::Future(quote! {
                    <Self as #h3::manifold::server::run::#action<'d, #route, #lane, #id>>::poll(
                        #state, #outcome, #requeue, (#driver, #life), #delivery, #conns, #parent,
                    )
                }));
            }
            if body {
                bodies = true;
                calls.push(Call::Body(quote! {
                    <Self as #h3::manifold::server::run::Body<'d, #lane, #id>>::poll(
                        #state, #outcome, #requeue, (#driver, #life), #quota, #conns, #parent,
                    )
                }));
            }
        }
        let poll = poll(context, queued, calls);
        let schedule = quote!(#fiber::dope_fiber::task::storage::fixed::schedule);
        let ready = quote!(#fiber::dope::core::driver::schedule::ready);
        let drive = quote! {
            #scope
            let #item = match #tasks.as_mut().select(#ready::node::owner::Scope::Any, #work) {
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
            #core::o3::mem::quota::Admission::Item(#poll)
        };
        let stop = quote!(::core::ops::ControlFlow::Break(()));
        let next = quote!(::core::ops::ControlFlow::Continue(()));
        let storage = quote!(<Self::Queued as #core::manifold::task::Storage<'d>>);
        let resume = if bodies {
            quote! {
                #scope
                let Some(mut #entry) = #tasks.entry(#task) else { return #stop };
                #storage::clear_held(#entry.value())?;
                #entry.wake();
                #next
            }
        } else {
            stop.clone()
        };
        let quotas = if context.plan.quotas.is_empty() {
            quote!(&mut ())
        } else {
            quote!(#this.#f_quotas)
        };
        let cancel = quote! {
            #scope
            let Some(#entry) = #tasks.entry(&#task) else { return #stop };
            #storage::cancel(#entry, #quotas);
            #next
        };
        Self {
            drive,
            resume,
            cancel,
        }
    }
}
