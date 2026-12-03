use crate::{
    app::{
        inputs::Serving,
        serve::{
            self, flat,
            handle::{self, dispatch::Shape},
        },
        spec::{Driver, Spec, State},
    },
    macros::tokens::local,
    runtime::paths::{Path, Paths},
};
mod h1;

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
        if let Some(inline) = &pair.0.route.entry.inline {
            return inline.maker(paths, spec, inline_t, ranges, driver, context);
        }
        let route = pair.0.route();
        quote! {
            <#route as #fiber::manifold::runtime::TaskRoute<
                #driver, #state, #inline_t, #ranges,
            >>::invoke_ready::<#env>
        }
    });
    quote!((#(#makes,)*))
}

pub(super) fn build<'source, 'spec>(
    paths: &Paths,
    source: &'source serve::ProtocolPlan<'spec>,
    exec: &serve::Execution<'source, 'spec>,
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
    let [f_tasks, f_makers, f_ids] = ["tasks", "task_producers", "ids"].map(local);
    let symbols = &source.spec.state_generics;
    let [n_bind, v_brand, v_ids] = symbols.locals(["__binding", "brand", "ids"]);
    let v_config = symbols.local("config");
    let v_tasks = symbols.local("tasks");
    let [l_env, g_brand] = symbols.lives(["env", "brand"]);
    let [g_id, g_mode, g_store, g_stamp, g_wire] =
        symbols.idents(["__ID", "__M", "__P", "__S", "__W"]);
    let g_part = symbols.ident("__CORE");
    let g_queued = symbols.ident("__Queued");
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let ns_fiber = &paths.fiber;
    use proc_macro2::TokenStream;
    use quote::{format_ident, quote};
    let spec = source.spec;
    let infer = spec.is_inferred();
    let v_makers = symbols.local("__makers");
    let schema = spec.route_plan.check_schema(paths, spec);
    let vis = &spec.vis;
    let api = &spec.name;
    let name = format_ident!("{}Inner", api);
    let core_id = format_ident!("{}Core", name);
    let state_ty = spec.state.ty();
    let generics = &spec.state_generics;
    let ctor = spec.constructors();
    let lives = &ctor.lifetimes;
    let decls = &ctor.parameters;
    let clauses = &ctor.predicates;
    let routes = &spec.route_bounds;
    let tasks = exec.tasks();
    let fibers = exec.fibers().len();
    let queued_b = exec.queued().next().is_some();
    let h1 = surface.is_some();
    let active = surface.map_or(!tasks.is_empty(), handle::H1Plan::has_tasks);
    let (_, makers) = exec.producers();
    let store_b = spec.requests(paths, tasks.iter().map(|task| task.route.entry));
    let make = |inline: &TokenStream, ranges: &TokenStream| {
        let values = if infer {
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
        (fibers != 0).then(|| quote!(#f_makers: #values,))
    };
    let future_b = &exec.slab_bounds;
    let identity = &exec.identity;
    let fiber = &exec.fiber;
    let dflat = flat::direct(paths, spec, exec);
    let h2flat = flat::queued(paths, spec, exec, true);
    let h3flat = flat::queued(paths, spec, exec, false);
    let dty = &dflat.ty;
    let qty = &g_queued;
    let direct_q = if active {
        tasks.iter().filter(|task| task.quota().is_some()).count()
    } else {
        0
    };
    let queued_q = exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let f_quotas = local("quotas");
    let v_quotas = symbols.local("quotas");
    let quota_f = (direct_q != 0).then(|| {
        quote! {
            #f_quotas: <#g_store as #ns_fiber::manifold::runtime::Storage>::Quota<
                [u32; #direct_q], [u32; #queued_q],
            >,
        }
    });
    let quota_mv = (direct_q != 0).then(|| quote!(#f_quotas: #v_quotas,));
    let core_def = &shape.core_generic_def;
    let prod_f = if fibers == 0 {
        TokenStream::new()
    } else {
        quote! { #f_makers: ( #( #makers, )* ), }
    };
    let prod_i = make(&quote!(()), &quote!(()));
    let store_f = if !queued_b {
        quote! {
            #[pin]
            #f_tasks:
                <#g_store as #ns_fiber::manifold::runtime::Storage>::DirectOnly<
                    #g_brand,
                    'd,
                    #dty,
                    #g_id,
                >,
        }
    } else {
        quote! {
            #[pin]
            #f_tasks:
                <#g_store as #ns_fiber::manifold::runtime::Storage>::Tasks<
                    #g_brand,
                    'd,
                    #dty,
                    #qty,
                    #g_id,
                >,
        }
    };
    let ids_f = (fibers != 0).then(|| {
        quote! {
            #f_ids: #ns_http::request::Seq<'d>,
        }
    });
    let ids_mv = (fibers != 0).then(|| quote! { #f_ids: #v_ids, });
    let ids_prep = if fibers == 0 {
        TokenStream::new()
    } else {
        quote! {
            let #v_ids = #ns_http::request::Seq::new(#n_bind.sequence());
        }
    };
    let fields = if !active {
        TokenStream::new()
    } else {
        quote! {
            #store_f
            #quota_f
            #prod_f
            #ids_f
        }
    };
    let direct_f = if !active {
        TokenStream::new()
    } else {
        quote!(#prod_i #f_tasks: #v_tasks, #ids_mv #quota_mv)
    };
    let queued_f = |inline: &TokenStream| {
        if !active {
            TokenStream::new()
        } else if !queued_b {
            quote!(#f_tasks: (), #quota_mv)
        } else {
            let prod_i = make(inline, &quote!(::core::convert::Infallible));
            quote!(#prod_i #f_tasks: #v_tasks, #ids_mv #quota_mv)
        }
    };
    let id_def = if !h1 {
        TokenStream::new()
    } else if !active {
        quote! {
            struct #identity<#g_brand, 'd, __TASK_ID: #ns_fiber::Identity> {
                driver: ::core::marker::PhantomData<
                    fn(&#g_brand (), &'d (), __TASK_ID) -> (&#g_brand (), &'d ()),
                >,
            }
        }
    } else {
        quote! {
            type #identity<#g_brand, 'd, __TASK_ID> =
                #ns_fiber::dope::core::executor::task::storage::fixed::Id<#g_brand, 'd, __TASK_ID>;
        }
    };
    let fdef = if !queued_b {
        quote! {
            enum #fiber<#g_brand, 'd, __TASK_ID: #ns_fiber::Identity> {
                __Never(
                    ::core::convert::Infallible,
                    ::core::marker::PhantomData<
                        fn(&#g_brand (), &'d (), __TASK_ID) -> (&#g_brand (), &'d ()),
                    >,
                ),
            }
        }
    } else {
        quote! {
            type #fiber<#g_brand, 'd, __TASK_ID> =
                #ns_fiber::dope::core::executor::task::storage::fixed::Id<#g_brand, 'd, __TASK_ID, #ns_fiber::o3::depot::arena::slab::external::Key<#ns_fiber::o3::base::num::Epoch>>;
        }
    };
    let extras = match surface {
        Some(plan) => h1::extras(
            paths, plan, source, exec, &core_id, &name, &ids_prep, &direct_f, entry,
        ),
        None => h1::Extras::default(),
    };
    let h1::Extras {
        definitions: defs,
        core_fields: core_f,
        public_methods: methods,
        core_initializers: core_i,
        entry,
    } = extras;
    let counts = flat::counts(paths, spec, exec, true);
    let empty_q = (direct_q != 0 && queued_q == 0).then(|| quote!(let #v_quotas = [];));
    let bind = |queued: &TokenStream,
                id: &TokenStream,
                target: &TokenStream,
                map: Option<&TokenStream>| {
        let mapped = map.map(|map| quote!(.map_err(#map)));
        if !queued_b {
            quote!(#empty_q)
        } else {
            quote! {
            let #v_tasks = #ns_fiber::o3::depot::capacity::Count::new(
                #v_config.capacity().min(u32::MAX as usize) as u32,
            );
            #counts
            #empty_q
            let #v_tasks = #ns_fiber::dope::core::executor::task::storage::fixed::schedule::Pool::<
                'd, #queued, #id, #target, #target,
            >::try_owned(#v_tasks, #n_bind.owners())#mapped?;
            let #v_tasks = #ns_fiber::dope::core::executor::task::storage::Scope::new(#v_tasks, #v_brand);
            }
        }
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
    let inferred = exec.outputs().map(|_| quote!(_, _)).collect::<Vec<_>>();
    let out_mark = quote!(fn() -> (#(#inferred,)*),);
    let v_state = generics.local("state");
    let ddef = &dflat.definition;
    let h2def = &h2flat.definition;
    let h3def = &h3flat.definition;
    let brand = active
        .then(|| quote!(#v_brand: #ns_fiber::o3::base::cell::region::Token<#ns_fiber::o3::base::cell::region::Identity<#g_brand>>,));
    let h3_id = symbols.ident("__H3_ID");
    let mut ports = Vec::new();
    if let Some(h3) = paths.h3() {
        let invokes = spec.invocations(
            paths,
            spec.route_specs
                .iter()
                .filter(|entry| !entry.mode.is_upgrade()),
            &quote!(()),
            &quote!(::core::convert::Infallible),
            false,
        );
        ports.push((
            quote!(try_h3),
            quote!(const #h3_id: ::core::primitive::u8,),
            quote!(#ns_fiber::dope::core::driver::route::KeyTag<#h3_id>),
            quote!(#ns_fiber::dope::manifold::network::wire::Identity),
            quote!(#h3::manifold::server::Handle<'d, #h3_id>),
            quote!(#h3::manifold::server::raw::Application<'d, #h3_id>),
            quote!(()),
            invokes,
            &h3flat,
        ));
    }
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
        let args = &ctor.arguments[..ctor.arguments.len() - 1];
        let types = decls.iter().filter_map(|param| match param {
            syn::GenericParam::Type(value) => Some(&value.ident),
            _ => None,
        });
        let driver_r = owns.then(|| quote!(&'d (),));
        quote! {
            #vis struct #name #impls(
                ::core::marker::PhantomData<fn() -> (#driver_r #(&#lives (),)* #(*const #types,)*)>
            );
            #vis type #api #public = #name<#driver_p #(#lives,)* #(#args,)* #state>;
        }
    } else {
        quote!(#vis struct #api;)
    };
    let h2_ctors = paths.h2().filter(|_| !infer).map(|h2| {
        let [g_fault, g_rpc, g_call, g_items, g_meta] =
            symbols.idents(["__FAULT", "__RPC", "__CALL", "__ITEMS", "__META"]);
        let l_bank = symbols.lifetime("__bank");
        let [v_plan, v_cap, v_mode, v_fault, v_proto, v_quota,
            v_reg, v_svc, v_core, v_bytes, helper] =
            symbols.locals(["plan", "task_cap", "mode", "fault", "__protocol",
                "__quota", "__registry", "service", "__core", "__bytes", "__core_h2"]);
        let prepare = quote!(#ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::PrepareError);
        let fail = quote!(#h2::server::runtime::startup::Failure);
        let never = quote!(::core::convert::Infallible);
        let connect = matches!(source.duplex.connect(), crate::app::serve::duplex::Connect::Enabled);
        let target = quote!(#h2::server::Target<'d, #g_id>);
        let binds = bind(
            &h2flat.inferred, &quote!(#g_id), &target,
            Some(&quote!(#fail::Router)),
        );
        let fields = queued_f(&never);
        let (task_b, _) = exec.task_bounds(paths, spec, &never, &never);
        let invoke_b = spec.invocations(
            paths,
            spec.route_specs.iter().filter(|entry| !entry.mode.is_upgrade()),
            &never, &never, false,
        );
        let brand_v = active.then(|| quote!(#v_brand,));
        let (quota, registry, reg_ty) = if queued_b {
            (
                quote!(#v_quota),
                quote!(#h2::server::task::registry::Table::new(#v_quota)),
                quote!(#h2::server::task::registry::Table),
            )
        } else {
            (quote!(_), quote!(()), quote!(()))
        };
        let plan = quote!(#h2::server::Plan<
            #ns_fiber::dope::manifold::app::receive::limits::Budget,
            #h2::server::Config,
            #h2::conn::config::Validated<#h2::ServerRole>,
        >);
        let common = quote! {
            'd: #l_env, #( #lives: #l_env, )*
            #g_id: #ns_fiber::Identity + 'd,
            #g_wire: #ns_fiber::dope::manifold::network::wire::Spec + 'd,
            #( #clauses, )* #( #routes )* #task_b #invoke_b
        };
        let entries = [false, true].into_iter().filter(|mixed| !*mixed || matches!(paths.grpc, Path::Found(_))).map(|mixed| {
            let (method, bank_l, params, svc_arg, service, bytes, failure, leaf, rpc_b) = if mixed {
                let grpc = &paths.grpc;
                let bank = quote!(&#l_bank #grpc::server::Bank<#g_rpc>);
                let selected = quote!(<#bank as #h2::server::app::Spec<'d, #g_id>>);
                (
                    quote!(try_h2_grpc),
                    quote!(#l_bank: #l_env,),
                    quote!(#g_rpc: #l_env, #g_call, #g_items, #g_meta,),
                    quote!(#v_svc: #bank,),
                    quote!(#v_svc),
                    quote!(#selected::layout(&#v_svc, &()).bytes()),
                    quote!(#selected::Failure),
                    quote!(#selected::Build),
                    quote! {
                        #g_items: ::core::iter::Iterator,
                        for<'__item> &'__item <#g_items as ::core::iter::Iterator>::Item:
                            #ns_fiber::o3::buffer::raw::Initializer,
                        #g_meta: ::core::default::Default + ::core::convert::From<#grpc::metadata::Decoded>,
                        #g_rpc: #grpc::server::call::raw::Application<
                            'd, Call = #grpc::server::call::raw::State<
                                'd, #g_call, #g_items, #grpc::Code, #g_meta,
                            >,
                        >,
                    },
                )
            } else {
                (quote!(try_h2), quote!(), quote!(), quote!(), quote!(()), quote!(0),
                    never.clone(), never.clone(), quote!())
            };
            quote! {
                #vis fn #method<
                    #g_brand: #l_env, #l_env, #bank_l #method_d
                    #params #g_id, #g_wire, #g_mode, #g_fault,
                >(
                    #brand
                    #v_state: &#l_env #state_ty,
                    #v_config: #ns_fiber::Config,
                    #v_plan: #h2::server::runtime::Tasks<#h2::server::Plan, #g_mode, #g_fault>,
                    #n_bind: #ns_fiber::dope::core::driver::Binding<'d>,
                    #svc_arg
                ) -> ::core::result::Result<
                    #h2::server::runtime::app::App<
                        'd, #g_id,
                        impl #h2::server::app::Spec<
                            'd, #g_id, Config = #h2::server::Config,
                            Failure = #failure, Build = #h2::server::task::Build<#leaf>,
                        > + #l_env,
                        #g_wire, #g_fault, #g_mode, #h2::server::task::timers::Disabled,
                    >,
                    #fail<#prepare>,
                >
                where
                    #common #rpc_b
                    #g_mode: #h2::server::task::Transport<'d, #g_id> + #l_env,
                    #g_fault: #h2::server::app::Fault<
                        'd, #g_wire, #failure, #g_id,
                        #h2::server::runtime::Build<#h2::server::task::Build<#leaf>>,
                    > + #l_env,
                {
                    let (#v_core, #v_proto, #v_reg, #v_mode, #v_fault) =
                        Self::#helper::<#g_id, #g_wire, #g_mode, #g_fault>(
                            #brand_v #v_state, #v_config, #v_plan, #n_bind, #bytes,
                        )?;
                    let app = #name {
                        #f_core: #v_core,
                        #f_life: #ns_core::life::mode::Disabled,
                        #f_stamp: (#v_reg, #service),
                    };
                    Ok(#h2::server::runtime::app::App::new(
                        app, #v_proto, #v_mode, #h2::server::task::timers::Disabled, #v_fault,
                    ))
                }
            }
        });
        quote! {
            #(#entries)*

            fn #helper<
                #g_brand: #l_env, #l_env, #method_d
                #g_id, #g_wire, #g_mode, #g_fault,
            >(
                #brand
                #v_state: &#l_env #state_ty,
                #v_config: #ns_fiber::Config,
                #v_plan: #h2::server::runtime::Tasks<#h2::server::Plan, #g_mode, #g_fault>,
                #n_bind: #ns_fiber::dope::core::driver::Binding<'d>,
                #v_bytes: usize,
            ) -> ::core::result::Result<
                (
                    impl #h2::server::task::raw::Worker<
                        'd, #g_id, Registry = #reg_ty,
                    > + #l_env,
                    #plan,
                    #reg_ty,
                    #g_mode,
                    #g_fault,
                ),
                #fail<#prepare>,
            >
            where
                #common
            {
                #schema
                let (#v_proto, #v_cap, #v_mode, #v_fault) = #v_plan.into_parts();
                let #v_proto = #v_proto.admit(#v_bytes).map_err(#fail::Protocol)?;
                #binds
                #ids_prep
                let #quota = #ns_fiber::o3::depot::capacity::Count::try_from(#v_cap)
                    .map_err(#fail::TaskCapacity)?
                    .nonzero().ok_or(#fail::ZeroTaskCapacity)?;
                let #v_reg = #registry;
                let #v_proto = #v_proto.try_connect::<#connect>().map_err(#fail::Protocol)?;
                Ok((
                    #core_id {
                        #core_i #fields #time_i
                        #f_state: #v_state,
                        #f_mark: ::core::marker::PhantomData::<(
                            #g_id, #g_wire, #ns_fiber::manifold::runtime::Prepared<#target>,
                            fn(&#g_brand ()) -> &#g_brand (), #out_mark
                        )>,
                    },
                    #v_proto, #v_reg, #v_mode, #v_fault,
                ))
            }
        }
    });
    let ctors =
        ports
            .into_iter()
            .filter(|_| !infer)
            .map(|(method, native, id, wire, target, app_ty, inline, invoke_b, queued)| {
                let fields = queued_f(&inline);
                let bind = bind(&queued.inferred, &id, &target, None);
                let (task_b, _) = exec.task_bounds(
                    paths, spec, &inline, &quote!(::core::convert::Infallible),
                );
                quote! {
                    #[inline(always)]
                    #vis fn #method<
                        #g_brand: #l_env,
                        #l_env,
                        #method_d
                        #native
                    >(
                        #brand
                        #v_state: &#l_env #state_ty,
                        #v_config: #ns_fiber::Config,
                        #n_bind: #ns_fiber::dope::core::driver::Binding<'d>,
                    ) -> ::core::result::Result<
                        impl #app_ty + #l_env,
                        #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::PrepareError,
                    >
                    where
                        'd: #l_env, #( #lives: #l_env, )*
                        #( #clauses, )* #( #routes )* #task_b #invoke_b
                    {
                        #schema
                        #bind
                        #ids_prep
                        ::core::result::Result::Ok(#name {
                            #f_core: #core_id {
                                #core_i
                                #fields
                                #time_i
                                #f_state: #v_state,
                                #f_mark: ::core::marker::PhantomData::<(
                                    #id,
                                    #wire,
                                    #ns_fiber::manifold::runtime::Prepared<#target>,
                                    fn(&#g_brand ()) -> &#g_brand (),
                                    #out_mark
                                )>,
                            },
                            #f_life: #ns_core::life::mode::Disabled,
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
        #id_def
        #fdef
        #[#ns_fiber::pin_project::pin_project(!Unpin)]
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

        #[#ns_fiber::pin_project::pin_project]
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
            #( #ctors )*
        }
    };
    (app, dflat, h2flat, h3flat, entry)
}
