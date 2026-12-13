pub(super) mod h2;

use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{self, flat, handle},
    macros::tokens::local,
    runtime::paths::{Path, Paths},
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

pub(super) fn key(
    paths: &Paths,
    brand: &syn::Lifetime,
    id: impl quote::ToTokens,
    active: bool,
) -> TokenStream {
    if !active {
        return quote!(::core::convert::Infallible);
    }
    let fiber = &paths.fiber;
    let core = &paths.core;
    quote!(#fiber::dope_fiber::task::storage::fixed::Id<
        #brand, 'd, #id, #core::o3::depot::arena::slab::external::Key<#core::o3::base::num::Epoch>,
    >)
}

fn poll(
    context: &handle::Context<'_, '_, '_>,
    queued: &flat::Flat,
    calls: Vec<Call>,
    scope: TokenStream,
    work: TokenStream,
    wake: Option<TokenStream>,
) -> TokenStream {
    let paths = context.paths;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let names = &context.plan.spec.state_generics;
    let [
        tasks,
        item,
        driver,
        state,
        cx,
        permit,
        arm,
        outcome,
        requeue,
    ] = names.idents([
        "__tasks",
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
                quote!(let #outcome = #fiber::task::Slot(#arm).chunk(#cx.admitted(#permit));),
                done,
            ),
            Call::Head(done) => (TokenStream::new(), done),
        };
        arms.push(quote! {
            #step
            let #requeue = #cx.into_requeue() == #fiber::dope_fiber::task::context::Requeue::Requested;
            let #state = #fiber::task::Slot(#state.into_parts().0);
            #finish
        });
    }
    let value = quote!(#state.parts_mut().0.value());
    let select = flat::select(paths, &queued.name, value, &arm, &arms);
    let choice = quote!(#fiber::dope_fiber::task::storage::fixed::schedule::result::Selection);
    let admit = quote!(#core::o3::mem::quota::Admission);
    quote! {
        let #item = match #tasks.as_mut().select(#scope, #work) {
            #choice::Idle => {
                #wake
                return #admit::Empty;
            }
            #choice::Yielded => {
                #wake
                return #admit::Exhausted;
            }
            #choice::Ready(#item) => #item,
        };
        let (mut #state, mut #cx, #permit) = #item.into_parts(#driver);
        #admit::Item(#select)
    }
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
        let wake = quote! {
            if let ::core::option::Option::Some(#parent) = #parent { #parent.wake(); }
        };
        if !has_task {
            return Self {
                drive: quote! {
                    #wake
                    #core::o3::mem::quota::Admission::Empty
                },
                resume: quote!(match *#task {}),
                cancel: quote!(match #task {}),
            };
        }

        let fiber = &context.paths.fiber;
        let [
            this,
            work,
            driver,
            tasks,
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
                    tagged = quote!((#key, #quota));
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
        let any = quote!(#fiber::dope::core::driver::schedule::ready::node::owner::Scope::Any);
        let poll = poll(context, queued, calls, any, quote!(#work), Some(wake));
        let drive = quote! {
            #scope
            #poll
        };
        let stop = quote!(::core::ops::ControlFlow::Break(()));
        let next = quote!(::core::ops::ControlFlow::Continue(()));
        let storage = quote!(<Self::Queued as #core::manifold::task::Storage>);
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
            #storage::cancel(#fiber::task::Slot(#entry), #quotas);
            #next
        };
        Self {
            drive,
            resume,
            cancel,
        }
    }
}
