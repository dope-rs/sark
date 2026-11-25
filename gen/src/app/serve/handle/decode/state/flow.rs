use super::Case;
use crate::{
    app::spec,
    macros::tokens::local,
    runtime::paths::Paths,
    types,
};

pub(super) fn render<'a, 'e: 'a>(
    paths: &Paths,
    spec: &spec::Spec,
    context: &types::Generics,
    context_bounds: &proc_macro2::TokenStream,
    prepared: &proc_macro2::TokenStream,
    state: &syn::Ident,
    family: &syn::Ident,
    family_items: &proc_macro2::TokenStream,
    cases: impl Iterator<Item = &'a Case<'e>> + Clone,
) -> proc_macro2::TokenStream {
    use quote::quote;

    let ns_core = &paths.core;
    let vis = &spec.vis;
    let context_parameters = context.declaration();
    let context_lives = &context.lifetimes;
    let context_params = &context.parameters;
    let scope = spec.request_scope(cases.clone().map(|case| case.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = &scope.arguments;
    let bounds = spec.request_bounds(paths, cases.clone().map(|case| case.entry));
    let [phase, next, map, fold, visit] =
        spec.state_generics.idents(["__Phase", "__Next", "__Map", "__Fold", "__Visit"]);
    let [v_fold, v_map, v_visit] = ["fold", "map", "visit"].map(local);
    let [v_body, v_slot, v_ret] = ["body", "slot", "retained"].map(local);
    let variants = cases.clone().map(|case| &case.variants);
    let inspect = cases.clone().map(|case| &case.inspect);
    let folds = cases.clone().map(|case| &case.fold);
    let bodies = cases.clone().map(|case| &case.body);
    let finish = cases.clone().map(|case| &case.finish);
    let maps = cases.clone().map(|Case { open, finished, open_fn, done_fn, .. }| {
        quote! {
            Self::#open(#v_slot, #v_body) => {
                let (#v_ret, #v_slot, #v_body) = #v_map.#open_fn(#v_slot, #v_body)?;
                ::core::ops::ControlFlow::Continue((#v_ret, #state::#open(#v_slot, #v_body)))
            },
            Self::#finished(#v_slot, #v_body) => {
                let (#v_ret, #v_slot, #v_body) = #v_map.#done_fn(#v_slot, #v_body)?;
                ::core::ops::ControlFlow::Continue((#v_ret, #state::#finished(#v_slot, #v_body)))
            },
        }
    });
    let open = cases.map(|case| {
        let Case { open, finished, policy, kind, .. } = case;
        let never = local("never");
        match kind {
            spec::Kind::Sync => quote! {
                Self::#open(#v_slot, #v_body) => #v_visit.sync(#v_slot, #v_body),
                Self::#finished(.., #never) => #phase::sync_done::<#policy, _>(#never),
            },
            spec::Kind::Fiber => quote! {
                Self::#open(#v_slot, #v_body) => #v_visit.task(#v_slot, #v_body),
                Self::#finished(.., #never) => match #never {},
            },
            spec::Kind::Stream | spec::Kind::Duplex => quote! {
                Self::#open(.., #never) | Self::#finished(.., #never) => match #never {},
            },
        }
    });
    quote! {
        #[doc(hidden)] #vis struct #family;
        #[doc(hidden)]
        #vis enum #state<#( #lives, )* #( #params, )* #phase: #ns_core::decode::state::Set>
        where #bounds
        { #( #variants )* }
        impl #context_parameters #ns_core::decode::state::Family<'d, #prepared> for #family
        where #context_bounds
        {
            #family_items
            type State<#phase: #ns_core::decode::state::Set> =
                #state<#( #lives, )* #( #args, )* #phase>;
        }
        impl<#( #context_lives, )* #( #context_params, )* #phase: #ns_core::decode::state::Set>
            #ns_core::decode::state::Flow<'d, #prepared, #phase> for #state<#( #lives, )* #( #args, )* #phase>
        where #context_bounds
        {
            type Family = #family;

            fn map_retain<
                #next: #ns_core::decode::state::Set,
                #map: #ns_core::decode::state::Map<'d, #prepared, #phase, #next>,
            >(self, #v_map: #map) ->
                ::core::ops::ControlFlow<#map::Break, (#map::Retained, #state<#( #lives, )* #( #args, )* #next>)>
            { match self { #( #maps )* } }

            fn fold<#fold: #ns_core::decode::state::Fold<'d, #prepared, #phase>>(
                self,
                #v_fold: #fold,
            ) -> #fold::Output { match self { #( #folds )* } }

            fn finish(self) -> ::core::result::Result<Self, Self>
            where #phase: #ns_core::decode::state::admit::End,
            { match self { #( #finish )* } }

            fn fold_open<#visit: #ns_core::decode::state::open::Fold<'d, #prepared, #phase>>(
                self, #v_visit: #visit,
            ) -> #visit::Output
            where #phase: #ns_core::decode::state::open::Set,
            { match self { #( #open )* } }
        }

        impl<#( #lives, )* #( #params, )* #phase: #ns_core::decode::state::Set>
            #ns_core::decode::state::body::Flow<#phase> for #state<#( #lives, )* #( #args, )* #phase>
        where #bounds
        {
            fn fold<#visit: #ns_core::decode::state::body::Fold<#phase>>(
                self,
                #v_visit: #visit,
            ) -> #visit::Output { match self { #( #bodies )* } }

            fn inspect<#visit: #ns_core::decode::state::body::Inspect<#phase>>(
                &mut self, #v_visit: #visit,
            ) -> #visit::Output { match self { #( #inspect )* } }
        }
    }
}
