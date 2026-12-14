use crate::{
    app::{
        inputs::Serving,
        serve::{
            self, app,
            bounds::{Bounds, Http},
            duplex,
        },
    },
    runtime::paths::{Path, Paths},
};

pub(in crate::app::serve) mod decode;
pub(super) mod dispatch;
mod h1;
mod head;
pub(in crate::app) mod router;
mod task;
mod tasks;

pub(super) use h1::plan::H1Plan;
use head::plan;

pub(super) struct Context<'view, 'source, 'spec> {
    pub(super) paths: &'view Paths,
    pub(super) h2: Option<(&'view Path, Bounds)>,
    pub(super) h3: Option<(&'view Path, Bounds)>,
    pub(super) plan: &'source serve::ProtocolPlan<'spec>,
    pub(super) name: syn::Ident,
    pub(super) core_ident: syn::Ident,
    pub(super) exec: &'view serve::Execution<'source, 'spec>,
    pub(super) sessions: duplex::Sessions,
}

fn guard_type(guards: &[syn::TypePath]) -> Option<proc_macro2::TokenStream> {
    let mut guards = guards.iter().rev();
    let last = guards.next()?;
    Some(guards.fold(
        quote::quote!(#last),
        |tail, head| quote::quote!((#head, #tail)),
    ))
}

impl<'view, 'source, 'spec> Context<'view, 'source, 'spec> {
    fn new(
        paths: &'view Paths,
        plan: &'source serve::ProtocolPlan<'spec>,
        exec: &'view serve::Execution<'source, 'spec>,
        h1: bool,
    ) -> Self {
        let name = quote::format_ident!("{}Inner", plan.spec.name);
        let core = quote::format_ident!("{}Core", name);
        Self {
            sessions: plan.duplex.sessions(paths, &plan.env, h1),
            paths,
            plan,
            name,
            core_ident: core,
            h2: paths.h2().map(|path| (path, Http::Two.bounds(paths, plan))),
            h3: paths
                .h3()
                .map(|path| (path, Http::Three.bounds(paths, plan))),
            exec,
        }
    }
}

pub(super) fn build<'source, 'spec>(
    paths: &Paths,
    plan: &'source serve::ProtocolPlan<'spec>,
    exec: &serve::Execution<'source, 'spec>,
    h1: Option<&H1Plan<'source, 'spec>>,
    entry: Option<&Serving>,
) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
    let context = Context::new(paths, plan, exec, h1.is_some());
    let dispatch = dispatch::Dispatch::build(paths, &context);
    let head = plan::build(
        paths,
        context.plan.spec,
        &dispatch.methods,
        &context.plan.entries,
        context.plan.duplex.connect(),
    );
    let (app, direct, h2_queue, h3_queue, entry) = app::build(&context, h1, &dispatch.shape, entry);
    let neutral = task::build(&context, &dispatch, &head, &h2_queue, &h3_queue);
    let duplex = context
        .sessions
        .direct
        .iter()
        .chain([&context.sessions.mux])
        .map(|session| &session.def);
    let h1 = h1.map(|plan| h1::build(paths, &context, plan, &dispatch, &head.names, &direct));
    (
        quote::quote! {
            #app
            #(#duplex)*
            #neutral
            #h1
        },
        entry,
    )
}
