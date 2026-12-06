use crate::{
    app::{
        inputs::Serving,
        serve::{self, app},
    },
    runtime::paths::Paths,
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
use task::body;

pub(super) struct Context<'view, 'source, 'spec> {
    pub(super) paths: &'view Paths,
    pub(super) plan: &'source serve::ProtocolPlan<'spec>,
    pub(super) name: syn::Ident,
    pub(super) core_ident: syn::Ident,
    pub(super) exec: &'view serve::Execution<'source, 'spec>,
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
    ) -> Self {
        let name = quote::format_ident!("{}Inner", plan.spec.name);
        let core = quote::format_ident!("{}Core", name);
        Self {
            paths,
            plan,
            name,
            core_ident: core,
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
) -> syn::Result<(proc_macro2::TokenStream, proc_macro2::TokenStream)> {
    let context = Context::new(paths, plan, exec);
    let dispatch = dispatch::Dispatch::build(paths, &context);
    let head = plan::build(
        paths,
        context.plan.spec,
        &dispatch.methods,
        &context.plan.entries,
        context.plan.duplex.connect(),
    );
    let body = body::build(paths, &context)?;
    let (app, direct, h2_queue, h3_queue, entry) = app::build(&context, h1, &dispatch.shape, entry);
    let tasks = tasks::Tasks::build(paths, &context, &h3_queue);
    let neutral = task::build(
        &context, &dispatch, &head, &tasks, &body, &h2_queue, &h3_queue,
    )?;
    let duplex = plan.duplex.definitions(paths, h1.is_some());
    let h1 = h1.map(|plan| h1::build(paths, &context, plan, &dispatch, &head.names, &direct));
    Ok((
        quote::quote! {
            #app
            #duplex
            #neutral
            #h1
        },
        entry,
    ))
}
