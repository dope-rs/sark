use crate::{
    app::{serve::handle, spec},
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) fn generate(
    paths: &Paths,
    ctx: &handle::Context<'_, '_, '_>,
    prep: &syn::Ident,
) -> proc_macro2::TokenStream {
    let [f_core, f_ids, f_makers] = ["core", "ids", "task_producers"].map(local);
    let [f_state, f_time] = ["state", "timer"].map(local);
    let symbols = &ctx.plan.spec.state_generics;
    let [n_body, n_insert] = symbols.locals(["__body", "__insert"]);

    let [n_prep, n_make] = symbols.locals(["__prepared", "__producer"]);
    let [n_req, n_id] = symbols.locals(["__request", "__sark_id"]);
    let [n_target, n_task] = symbols.locals(["__target", "__task"]);
    let [v_head, v_this] = symbols.locals(["head", "this"]);
    use quote::quote;

    let ns_core = &paths.core;

    let flat = crate::app::serve::flat::name(ctx.plan.spec, true);
    let state = ctx.plan.spec.state.ty();
    let environment = symbols.lifetime("env");
    let f_quotas = local("quotas");
    let fibers = ctx.exec.fibers().iter().copied().map(|(task, fiber)| {
        let request = task.route.entry.schema(paths, state, &environment);
        let own = quote!(<#request as #ns_core::route::Own>);
        let var = task.prepared();
        let slot = task.request();
        let field = syn::Index::from(fiber.slot);
        let kind = task.phase("Future");
        let admission = task.scheduled_admission(paths, symbols, fiber, proc_macro2::TokenStream::new());
        let debit = fiber
            .quota
            .map(|index| quote!(#v_this.#f_quotas[#index] -= 1;));
        quote! {
            #prep::#var(#slot {
                head: #v_head,
            }) => {
                #admission
                let #n_id = #v_this.#f_ids.try_next().map_err(
                    #ns_core::manifold::task::Error::Sequence,
                )?;
                let #v_head = <<#request as #ns_core::route::Schema>::Head
                    as #ns_core::request::raw::Projection<#request>>::retain(#v_head);
                let #n_req = #own::buffered(#v_head, #n_id, #n_body);
                let #n_make = #v_this.#f_makers.#field;
                let #n_task = #n_make((
                    #n_req,
                    *#v_this.#f_state,
                    *#v_this.#f_time,
                ));
                let #n_task = #n_insert.insert((#flat::#kind { future: #n_task, id: #n_id }, #n_target));
                #debit
                ::core::result::Result::Ok(
                    #n_task,
                )
            }
        }
    });
    let has_prepared = ctx.plan.entries.iter()
        .any(|item| matches!(item.kind, spec::Kind::Fiber | spec::Kind::Duplex));
    let rejected = ctx
        .plan
        .entries
        .iter()
        .filter(|route| route.kind != spec::Kind::Fiber
            && (!has_prepared || route.kind == spec::Kind::Duplex))
        .map(|route| {
            let var = &route.prepared;
            quote! {
                #prep::#var(..) =>
                    ::core::result::Result::Err(
                        #ns_core::manifold::task::Error::Unsupported,
                    )
            }
        });
    let arms = fibers
        .chain(rejected)
        .collect::<Vec<proc_macro2::TokenStream>>();
    let project = (!ctx.exec.fibers().is_empty()).then(|| quote! {
        let mut #v_this = self.project().#f_core.project();
    });
    quote! {
        #project
        match #n_prep {
            #( #arms, )*
        }
    }
}
