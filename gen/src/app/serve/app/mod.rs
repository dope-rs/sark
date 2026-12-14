use crate::{
    app::{
        inputs::Serving,
        serve::{
            self,
            flat::{self, queued},
            handle::{self, dispatch::Shape},
        },
        spec::{Driver, Spec, State},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};
mod dual;
mod h1;
mod h2;

pub(super) fn produces(
    paths: &Paths,
    spec: &Spec,
    exec: &serve::Execution<'_, '_>,
    inline_t: &proc_macro2::TokenStream,
    ranges: &proc_macro2::TokenStream,
    driver: &syn::Lifetime,
    context: Option<&proc_macro2::TokenStream>,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let fiber = &paths.fiber;
    let (state, env) = if spec.is_inferred() {
        (quote!(_), syn::parse_quote!('_))
    } else {
        let state = spec.state.ty();
        (quote!(#state), spec.state_generics.lifetime("env"))
    };
    let makes = exec.fibers().iter().map(|pair| {
        let Some(inline) = &pair.0.route.entry.inline else {
            let route = pair.0.route();
            return quote! {
                <#route as #fiber::manifold::runtime::TaskRoute<
                    #driver, #state, #inline_t, #ranges,
                >>::invoke_ready::<#env>
            };
        };
        let core = &paths.core;
        let request = &inline.request;
        let [admitted, state_v, timer_v] =
            spec.state_generics
                .idents(["__request", "__state", "__timer"]);
        let syn::ExprClosure {
            attrs,
            lifetimes: lives,
            constness: constant,
            asyncness: asyn,
            capture,
            inputs_begin: open,
            inputs,
            inputs_end: close,
            output,
            body,
            ..
        } = &inline.closure;
        let args = inputs.iter();
        let values = [&admitted, &state_v, &timer_v];
        let closure = quote! {
            #(#attrs)* #lives #constant #asyn #capture
            #open (#admitted, #state_v, #timer_v): (
                <#request as #core::route::Own<#driver, #inline_t, #ranges>>::Ready,
                &#env #state,
                #fiber::dope::core::driver::schedule::clock::timer::Timer<#driver>,
            ) #close #output {
                #(let #args = #values;)*
                #body
            }
        };
        let business = match context {
            Some(context) => quote!((#context, #closure)),
            None => closure,
        };
        quote!({ use #fiber::dope; #fiber::fiber!(#driver => #business) })
    });
    quote!((#(#makes,)*))
}

pub(super) fn build<'source, 'spec>(
    context: &handle::Context<'_, 'source, 'spec>,
    surface: Option<&handle::H1Plan<'source, 'spec>>,
    shape: &Shape,
    entry: Option<&Serving>,
) -> (
    proc_macro2::TokenStream,
    flat::Flat,
    flat::Flat,
    flat::Flat,
    proc_macro2::TokenStream,
) {
    let paths = context.paths;
    let source = context.plan;
    let exec = context.exec;
    let [f_tasks, f_makers, f_ids] = ["tasks", "task_producers", "ids"].map(local);
    let symbols = &source.spec.state_generics;
    let [n_bind, v_brand, v_config, v_state] =
        symbols.idents(["__binding", "brand", "config", "state"]);
    let [v_tasks, v_ids, v_quotas] = symbols.idents(["tasks", "ids", "quotas"]);
    let [l_env, g_brand] = symbols.lives(["env", "brand"]);
    let [g_id, g_mode, g_store, g_stamp, g_wire, g_part, g_queued] =
        symbols.idents(["__ID", "__M", "__P", "__S", "__W", "__CORE", "__Queued"]);
    let ns_core = &paths.core;
    let ns_fiber = &paths.fiber;
    use proc_macro2::TokenStream;
    use quote::quote;
    let spec = source.spec;
    let infer = spec.is_inferred();
    let schema = &source.schema.checks;
    let vis = spec.vis.member();
    let api = &spec.name;
    let api_vis = spec.vis.item([api]);
    let name = &context.name;
    let core_id = &context.core_ident;
    let state_ty = spec.state.ty();
    let ctor = spec.constructors();
    let lives = &ctor.lifetimes;
    let decls = &ctor.parameters;
    let clauses = &ctor.predicates;
    let routes = &source.schema.routes;
    let fibers = exec.fibers().len();
    let active = shape.core.queued;
    let h1 = surface.is_some();
    let store_b = &exec.storage;
    let future_b = &exec.slab_bounds;
    let dflat = flat::direct(paths, spec, exec);
    let h2flat = queued::build(paths, source, exec, true);
    let h3flat = queued::build(paths, source, exec, false);
    let dty = &dflat.ty;
    let count = source.quotas.len();
    let f_quotas = local("quotas");
    let quota_f = (count != 0).then(|| quote!(#f_quotas: [u32; #count],));
    let quota_mv = (count != 0).then(|| quote!(#f_quotas: #v_quotas,));
    let core_def = &shape.core_generic_def;
    let fields = active.then(|| {
        let prod = (fibers != 0).then(|| {
            let (_, makers) = exec.producers();
            quote! {
                #f_makers: (#(#makers,)*),
                #f_ids: #ns_core::request::Seq<'d>,
            }
        });
        quote! {
            #[pin]
            #f_tasks: <#g_store as #ns_fiber::manifold::runtime::Storage>::Tasks<
                #g_brand, 'd, #dty, #g_queued, #g_id,
            >,
            #quota_f
            #prod
        }
    });
    let ids_mv = (fibers != 0).then(|| quote! { #f_ids: #v_ids, });
    let ids_prep = if fibers == 0 {
        TokenStream::new()
    } else {
        quote! {
            let #v_ids = #ns_core::request::Seq::new(#n_bind.sequence());
        }
    };
    let make = |inline: &TokenStream, ranges: &TokenStream| {
        if !active {
            return TokenStream::new();
        }
        let prod = (fibers != 0).then(|| {
            let values = if infer {
                let v_makers = symbols.ident("__makers");
                quote!(#v_makers)
            } else {
                produces(
                    paths,
                    spec,
                    exec,
                    inline,
                    ranges,
                    &syn::parse_quote!('d),
                    None,
                )
            };
            quote!(#f_makers: #values,)
        });
        quote!(#prod #f_tasks: #v_tasks, #ids_mv #quota_mv)
    };
    let brand = active
        .then(|| quote!(#v_brand: #ns_fiber::o3::base::cell::region::Token<#ns_fiber::o3::base::cell::region::Identity<#g_brand>>,));
    let counts = active.then(|| {
        let counts = flat::counts(paths, source, exec);
        quote! {
            let #v_tasks = #ns_fiber::o3::depot::capacity::Count::new(
                #v_config.capacity().min(u32::MAX as usize) as u32,
            );
            #counts
        }
    });
    let extras = match surface {
        Some(plan) => {
            let direct = make(&quote!(()), &quote!(()));
            h1::extras(
                context,
                plan,
                &ids_prep,
                &direct,
                brand.as_ref(),
                counts.as_ref(),
                entry,
            )
        }
        None => h1::Extras::default(),
    };
    let h1::Extras {
        definitions: defs,
        core_fields: core_f,
        public_methods: methods,
        core_initializers: core_i,
        entry,
    } = extras;
    let bind = |queued: &TokenStream,
                id: &TokenStream,
                target: &TokenStream,
                map: Option<&TokenStream>| {
        let mapped = map.map(|map| quote!(.map_err(#map)));
        counts.as_ref().map(|counts| {
            quote! {
            #counts
            let #v_tasks = #ns_fiber::dope_fiber::task::storage::fixed::schedule::Pool::<
                'd, #queued, #id, #target, #target,
            >::try_owned(#v_tasks, #n_bind.owners())#mapped?;
            let #v_tasks = #ns_fiber::dope_fiber::task::storage::Scope::new(#v_tasks, #v_brand);
            }
        })
    };
    let [f_time, f_life, f_state] = ["timer", "lifecycle", "state"].map(local);
    let time_f = (fibers != 0).then(|| {
        quote! {
            #f_time: #ns_fiber::dope::core::driver::schedule::clock::timer::Timer<'d>,
        }
    });
    let time_i = (fibers != 0).then(|| quote!(#f_time: #n_bind.timer(),));
    let [f_mark, f_core, f_stamp] = ["marker", "core", "stamp"].map(local);
    let out_tys = exec.outputs().map(|inline| &inline.output);
    let bound_ts = exec.outputs().map(|inline| &inline.bound);
    let out_mark = quote!(fn() -> (),);
    let ddef = &dflat.definition;
    let h2def = &h2flat.definition;
    let h3def = &h3flat.definition;
    let owns =
        matches!(spec.state, State::Declared { .. }) && matches!(spec.driver, Driver::Present);
    let driver_p = owns.then(|| quote!('d,));
    let method_d = (!owns).then(|| quote!('d,));
    let app_ty = spec.ty();
    let impls = matches!(spec.state, State::Declared { .. })
        .then(|| quote!(<#driver_p #(#lives,)* #(#decls,)*>));
    let declared = if let State::Declared {
        application: name,
        generics,
        state,
        ..
    } = &spec.state
    {
        let public = generics.declaration();
        let paired = if spec.dual {
            Some(dual::build(paths, spec, state, generics, h1, active))
        } else {
            None
        };
        let mut declared = decls.iter();
        let _state = declared.next_back();
        let args = crate::types::arguments(declared);
        let types = decls.iter().filter_map(|param| match param {
            syn::GenericParam::Type(value) => Some(&value.ident),
            _ => None,
        });
        let driver_r = owns.then(|| quote!(&'d (),));
        quote! {
            #vis struct #name #impls(
                ::core::marker::PhantomData<fn() -> (#driver_r #(&#lives (),)* #(*const #types,)*)>
            );
            #api_vis type #api #public = #name<#driver_p #(#lives,)* #args #state>;
            #paired
        }
    } else {
        quote!(#api_vis struct #api;)
    };
    let (h2, h3) = if infer {
        (None, None)
    } else {
        (context.h2.as_ref(), context.h3.as_ref())
    };
    let prepare =
        |id: &TokenStream, wire: &TokenStream, target: &TokenStream, inline: &TokenStream| {
            let fields = make(inline, &quote!(::core::convert::Infallible));
            quote! {
                #core_id {
                    #core_i #fields #time_i
                    #f_state: #v_state,
                    #f_mark: ::core::marker::PhantomData::<(
                        #id, #wire, #ns_fiber::manifold::runtime::Prepared<#target>,
                        fn(&#g_brand ()) -> &#g_brand (), #out_mark
                    )>,
                }
            }
        };
    let h2_ctors = h2.map(|(h2, calls)| {
        let id = quote!(#g_id);
        let target = quote!(#h2::server::Target<'d, #g_id>);
        let binds = bind(
            &h2flat.inferred,
            &id,
            &target,
            Some(&quote!(#h2::server::runtime::startup::Failure::Router)),
        );
        let core = prepare(
            &id,
            &quote!(#g_wire),
            &target,
            &quote!(::core::convert::Infallible),
        );
        h2::constructors(
            context,
            (h2, &calls.routes),
            &method_d,
            &brand,
            schema,
            (binds, &ids_prep),
            core,
        )
    });
    let h3_ctor = h3.map(|(h3, calls)| {
        let calls = &calls.routes;
        let h3_id = symbols.ident("__H3_ID");
        let id = quote!(#ns_fiber::dope::core::driver::route::KeyTag<#h3_id>);
        let target = quote!(#h3::manifold::server::Handle<'d, #h3_id>);
        let unit = quote!(());
        let core = prepare(
            &id,
            &quote!(#ns_fiber::dope::manifold::network::wire::Identity),
            &target,
            &unit,
        );
        let bind = bind(&h3flat.inferred, &id, &target, None);
        quote! {
            #vis fn try_h3<
                #g_brand: #l_env,
                #l_env,
                #method_d
                const #h3_id: ::core::primitive::u8,
            >(
                #brand
                #v_state: &#l_env #state_ty,
                #v_config: #ns_fiber::Config,
                #n_bind: #ns_fiber::dope::core::driver::Binding<'d>,
            ) -> ::core::result::Result<
                impl #h3::manifold::server::run::Application<'d, #h3_id> + #l_env,
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::PrepareError,
            >
            where
                'd: #l_env, #( #lives: #l_env, )*
                #( #clauses, )* #routes #calls
            {
                #schema
                #bind
                #ids_prep
                ::core::result::Result::Ok(#name {
                    #f_core: #core,
                    #f_life: #ns_core::life::mode::Disabled(()),
                    #f_stamp: (),
                })
            }
        }
    });
    let app = quote! {
        #defs
        #ddef
        #h2def
        #h3def
        #[::pin_project::pin_project(!Unpin)]
        struct #core_id #core_def
        where
            #store_b
            #(#future_b)*
        {
            #core_f
            #fields
            #time_f
            #f_state: &#l_env #state_ty,
            #f_mark: ::core::marker::PhantomData<
                (#g_id, #g_wire, #g_store, fn(&#g_brand ()) -> &#g_brand (),
                    fn() -> (#(#out_tys,)* #(#bound_ts,)*)),
            >,
        }

        #[::pin_project::pin_project]
        struct #name<#g_part, #g_mode, #g_stamp> {
            #[pin]
            #f_core: #g_part,
            #f_life: #g_mode,
            #f_stamp: #g_stamp,
        }

        #declared

        impl #impls #app_ty {
            #methods
            #h2_ctors
            #h3_ctor
        }
    };
    (app, dflat, h2flat, h3flat, entry)
}
