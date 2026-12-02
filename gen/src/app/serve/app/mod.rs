use crate::{
    app::serve::{self, flat, handle},
    macros::tokens::local,
    runtime::paths::Paths,
};
mod h1;

pub(super) fn produces(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
    inline_type: &proc_macro2::TokenStream,
    ranges: &proc_macro2::TokenStream,
    driver: &syn::Lifetime,
    context: Option<&proc_macro2::TokenStream>,
    ready: bool,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let fiber = &paths.fiber;
    let (state, env) = if spec.inferred_state() {
        (quote!(_), syn::parse_quote!('_))
    } else {
        let state = spec.state.ty();
        (quote!(#state), spec.state_generics.lifetime("env"))
    };
    let invoke = if ready {
        quote!(invoke_ready)
    } else {
        quote!(invoke_task)
    };
    let makes = exec.fibers().iter().map(|pair| {
        if let Some(inline) = &pair.0.route.entry.inline {
            return inline.maker(paths, spec, inline_type, ranges, driver, context, ready);
        }
        let route = pair.0.route();
        quote! {
            <#route as #fiber::manifold::runtime::TaskRoute<
                #driver, #state, #inline_type, #ranges,
            >>::#invoke::<#env>
        }
    });
    quote!((#(#makes,)*))
}

pub(super) fn build<'source, 'spec>(
    paths: &Paths,
    source: &'source serve::ProtocolPlan<'spec>,
    exec: &serve::Execution<'source, 'spec>,
    surface: Option<&handle::H1Plan<'source, 'spec>>,
    shape: &handle::dispatch::Shape,
    entry: Option<&crate::app::inputs::Serving>,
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
    let inferred_state = spec.inferred_state();
    let v_makers = symbols.local("__makers");
    let schema = spec.route_plan.check_schema(paths, spec);
    let vis = &spec.vis;
    let api = &spec.name;
    let name = format_ident!("{}Inner", api);
    let core_id = format_ident!("{}Core", name);
    let state_ty = spec.state.ty();
    let generics = &spec.state_generics;
    let construction = spec.constructor_generics();
    let lives = &construction.lifetimes;
    let decls = &construction.parameters;
    let clauses = &construction.predicates;
    let routes = &spec.route_bounds;
    let tasks = exec.tasks();
    let fibers = exec.fibers().len();
    let has_queued = exec.queued().next().is_some();
    let h1 = surface.is_some();
    let has_tasks = surface.map_or(!tasks.is_empty(), handle::H1Plan::has_tasks);
    let destinations = {
        let target = flat::destination(spec);
        let direct = h1 && !tasks.is_empty();
        let queued = paths.h2().is_some() || paths.h3().is_some();
        let heads: Vec<_> = tasks
            .iter()
            .copied()
            .filter(|task| {
                queued
                    && task.route.entry.method == crate::app::route::Method::Head
                    && (task.is_stream() || matches!(task.route.mode, serve::Mode::Stream { .. }))
            })
            .map(serve::Task::slot)
            .collect();
        if direct || !heads.is_empty() {
            let from = direct.then(|| {
                quote! {
                    impl<A, const SLOT: usize> ::core::convert::From<A> for #target<A, SLOT> {
                        fn from(storage: A) -> Self { Self { storage } }
                    }
                }
            });
            quote! {
                struct #target<A, const SLOT: usize> { storage: A }
                #from
                #(
                    impl<S> #ns_core::manifold::task::response::StreamSlot<S>
                        for #target<(), #heads>
                    {
                        type Owner = ();
                        fn insert(self, source: Option<S>) { drop(source); }
                    }
                )*
            }
        } else {
            TokenStream::new()
        }
    };
    let (_, makers) = exec.producers();
    let storage_bounds = spec.request_bounds(paths, tasks.iter().map(|task| task.route.entry));
    let producers = |inline: &TokenStream, ranges: &TokenStream, ready: bool| {
        let values = if inferred_state {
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
                ready,
            )
        };
        (fibers != 0).then(|| quote!(#f_makers: #values,))
    };
    let future_bounds = &exec.slab_bounds;
    let identity = &exec.identity;
    let fiber = &exec.fiber;
    let dflat = flat::direct(paths, spec, exec);
    let h2flat = flat::queued(paths, spec, exec, true);
    let h3flat = flat::queued(paths, spec, exec, false);
    let dty = &dflat.ty;
    let qty = &g_queued;
    let direct_quota = if has_tasks {
        tasks
            .iter()
            .filter(|task| task.capacity().is_some())
            .count()
    } else {
        0
    };
    let queued_quota = exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let f_quotas = local("quotas");
    let v_quotas = symbols.local("quotas");
    let quota_field = (direct_quota != 0).then(|| {
        quote! {
            #f_quotas: <#g_store as #ns_fiber::manifold::runtime::Storage>::Quota<
                [u32; #direct_quota], [u32; #queued_quota],
            >,
        }
    });
    let quota_move = (direct_quota != 0).then(|| quote!(#f_quotas: #v_quotas,));
    let core_def = &shape.core_generic_def;
    let prod_f = if fibers == 0 {
        TokenStream::new()
    } else {
        quote! { #f_makers: ( #( #makers, )* ), }
    };
    let prod_i = producers(&quote!(()), &quote!(()), false);
    let store_f = if !has_queued {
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
    let fields = if !has_tasks {
        TokenStream::new()
    } else {
        quote! {
            #store_f
            #quota_field
            #prod_f
            #ids_f
        }
    };
    let direct_fields = if !has_tasks {
        TokenStream::new()
    } else {
        quote!(#prod_i #f_tasks: #v_tasks, #ids_mv #quota_move)
    };
    let queued_fields = |inline: &TokenStream| {
        if !has_tasks {
            TokenStream::new()
        } else if !has_queued {
            quote!(#f_tasks: (), #quota_move)
        } else {
            let prod_i = producers(inline, &quote!(::core::convert::Infallible), true);
            quote!(#prod_i #f_tasks: #v_tasks, #ids_mv #quota_move)
        }
    };
    let id_def = if !h1 {
        TokenStream::new()
    } else if !has_tasks {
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
    let fdef = if !has_queued {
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
                #ns_fiber::dope::core::executor::task::storage::fixed::schedule::Id<#g_brand, 'd, __TASK_ID>;
        }
    };
    let extras = match surface {
        Some(plan) => h1::extras(
            paths,
            plan,
            source,
            exec,
            &core_id,
            &name,
            &ids_prep,
            &direct_fields,
            entry,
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
    let empty_quota = (direct_quota != 0 && queued_quota == 0).then(|| quote!(let #v_quotas = [];));
    let bind = |queued: &TokenStream, id: &TokenStream, target: &TokenStream| {
        if !has_queued {
            quote!(#empty_quota)
        } else {
            quote! {
            let #v_tasks = #ns_fiber::o3::depot::capacity::Count::new(
                #v_config.capacity().min(u32::MAX as usize) as u32,
            );
            #counts
            #empty_quota
            let #v_tasks = #ns_fiber::dope::core::executor::task::storage::fixed::schedule::Storage::<
                'd, #queued, #id, #target, #target,
            >::try_owned(#v_tasks, #n_bind.owners())?;
            let #v_tasks = #ns_fiber::dope::core::executor::task::storage::scope::Scope::new(#v_tasks, #v_brand);
            }
        }
    };
    let [f_time, f_life, f_state] = ["timer", "lifecycle", "state"].map(local);
    let time_field = (fibers != 0).then(|| {
        quote! {
            #f_time: #ns_fiber::dope::core::driver::schedule::clock::timer::Timer<'d>,
        }
    });
    let time_init = (fibers != 0).then(|| quote!(#f_time: #n_bind.timer(),));
    let [f_mark, f_core, f_stamp] = ["marker", "core", "stamp"].map(local);
    let output_types = exec.outputs().map(|inline| &inline.output);
    let bound_types = exec.outputs().map(|inline| &inline.bound);
    let inferred = exec.outputs().map(|_| quote!(_, _)).collect::<Vec<_>>();
    let output_mark = quote!(fn() -> (#(#inferred,)*),);
    let v_state = generics.local("state");
    let ddefinition = &dflat.definition;
    let h2definition = &h2flat.definition;
    let h3definition = &h3flat.definition;
    let brand = has_tasks
        .then(|| quote!(#v_brand: #ns_fiber::o3::base::cell::region::Token<#ns_fiber::o3::base::cell::region::Identity<#g_brand>>,));
    let h3_id = symbols.ident("__H3_ID");
    let mut protocols = Vec::new();
    if let Some(h2) = paths.h2() {
        let invocation = spec.invoke_bounds(
            paths,
            spec.route_specs.iter().filter(|entry| !entry.upgrade),
            &quote!(::core::convert::Infallible),
            &quote!(::core::convert::Infallible),
            false,
        );
        protocols.push((
            quote!(try_h2),
            quote!(
                #g_wire: #ns_fiber::dope::manifold::network::wire::Spec + #l_env,
                #g_id: #ns_fiber::Identity + 'd,
            ),
            quote!(#g_id),
            quote!(#g_wire),
            quote!(#h2::server::Target<'d, #g_id>),
            quote!(#h2::server::task::TaskCases<'d, #g_id>),
            quote!(::core::convert::Infallible),
            invocation,
            &h2flat,
        ));
    }
    if let Some(h3) = paths.h3() {
        let invocation = spec.invoke_bounds(
            paths,
            spec.route_specs.iter().filter(|entry| !entry.upgrade),
            &quote!(()),
            &quote!(::core::convert::Infallible),
            false,
        );
        protocols.push((
            quote!(try_h3),
            quote!(const #h3_id: ::core::primitive::u8,),
            quote!(#ns_fiber::dope::core::driver::route::KeyTag<#h3_id>),
            quote!(#ns_fiber::dope::manifold::network::wire::Identity),
            quote!(#h3::manifold::server::Handle<'d, #h3_id>),
            quote!(#h3::manifold::server::Application<'d, #h3_id>),
            quote!(()),
            invocation,
            &h3flat,
        ));
    }
    let owned_driver =
        spec.declaration.is_some() && matches!(spec.driver, crate::app::spec::Driver::Present);
    let driver_parameter = owned_driver.then(|| quote!('d,));
    let method_driver = (!owned_driver).then(|| quote!('d,));
    let application = spec.application_type();
    let implementation = spec
        .declaration
        .as_ref()
        .map(|_| quote!(<#driver_parameter #(#lives,)* #(#decls,)*>));
    let declaration = if let Some(declaration) = &spec.declaration {
        let name = &declaration.application;
        let public = declaration.generics.declaration();
        let state = &declaration.state;
        let arguments = &construction.arguments[..construction.arguments.len() - 1];
        let types = decls.iter().filter_map(|parameter| match parameter {
            syn::GenericParam::Type(value) => Some(&value.ident),
            _ => None,
        });
        let driver_borrow = owned_driver.then(|| quote!(&'d (),));
        quote! {
            #vis struct #name #implementation(
                ::core::marker::PhantomData<fn() -> (#driver_borrow #(&#lives (),)* #(*const #types,)*)>
            );
            #vis type #api #public = #name<#driver_parameter #(#lives,)* #(#arguments,)* #state>;
        }
    } else {
        quote!(#vis struct #api;)
    };
    let constructors =
        protocols
            .into_iter()
            .filter(|_| !inferred_state)
            .map(|(method, native, id, wire, target, application, inline, invoke_bounds, queued)| {
                let fields = queued_fields(&inline);
                let bind = bind(&queued.inferred, &id, &target);
                let (task_bounds, _) = exec.task_bounds(
                    paths, spec, &inline, &quote!(::core::convert::Infallible), true,
                );
                quote! {
                    #[inline(always)]
                    #vis fn #method<
                        #g_brand: #l_env,
                        #l_env,
                        #method_driver
                        #native
                    >(
                        #brand
                        #v_state: &#l_env #state_ty,
                        #v_config: #ns_fiber::Config,
                        #n_bind: #ns_fiber::dope::core::driver::Binding<'d>,
                    ) -> ::core::result::Result<
                        impl #application + #l_env,
                        #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::PrepareError,
                    >
                    where
                        'd: #l_env, #( #lives: #l_env, )*
                        #( #clauses, )* #( #routes )* #task_bounds #invoke_bounds
                    {
                        #schema
                        #bind
                        #ids_prep
                        ::core::result::Result::Ok(#name {
                            #f_core: #core_id {
                                #core_i
                                #fields
                                #time_init
                                #f_state: #v_state,
                                #f_mark: ::core::marker::PhantomData::<(
                                    #id,
                                    #wire,
                                    #ns_fiber::manifold::runtime::Prepared<#target>,
                                    fn(&#g_brand ()) -> &#g_brand (),
                                    #output_mark
                                )>,
                            },
                            #f_life: #ns_core::life::mode::Disabled,
                            #f_stamp: (),
                        })
                    }
                }
            });
    let app = quote! {
        #destinations
        #defs
        #ddefinition
        #h2definition
        #h3definition
        #id_def
        #fdef
        #[#ns_fiber::pin_project::pin_project(!Unpin)]
        struct #core_id #core_def
        where
            #storage_bounds
            #(#future_bounds)*
        {
            #core_f
            #fields
            #time_field
            #f_state: &#l_env #state_ty,
            #f_mark: ::core::marker::PhantomData<
                (#g_id, #g_wire, #g_store, fn(&#g_brand ()) -> &#g_brand (),
                    fn() -> (#(#output_types,)* #(#bound_types,)*)),
            >,
        }

        #[#ns_fiber::pin_project::pin_project]
        struct #name<#g_part, #g_mode, #g_stamp> {
            #[pin]
            #f_core: #g_part,
            #f_life: #g_mode,
            #[pin]
            #f_stamp: #g_stamp,
        }

        #declaration

        impl #implementation #application {
            #methods
            #( #constructors )*
        }
    };
    (app, dflat, h2flat, h3flat, entry)
}
