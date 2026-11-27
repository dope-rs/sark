use crate::{
    app::serve::{self, flat, handle},
    macros::tokens::local,
    runtime::paths::Paths,
};
mod h1;

pub(super) fn build<'source, 'spec>(
    paths: &Paths,
    source: &'source serve::ProtocolPlan<'spec>,
    exec: &serve::Execution<'source, 'spec>,
    surface: Option<&handle::H1Plan<'source, 'spec>>,
    contract: &proc_macro2::TokenStream,
    shape: &handle::dispatch::Shape,
) -> (proc_macro2::TokenStream, flat::Flat, flat::Flat) {
    let [f_tasks, f_makers, f_ids] = ["tasks", "task_producers", "ids"].map(local);
    let symbols = &source.spec.state_generics;
    let [n_bind, v_brand, v_ids] = symbols.locals(["__binding", "brand", "ids"]);
    let v_config = symbols.local("config");
    let v_tasks = symbols.local("tasks");
    let [l_env, g_brand] = symbols.lives(["env", "brand"]);
    let [g_id, g_mode, g_store, g_stamp, g_wire] =
        symbols.idents(["__ID", "__M", "__P", "__S", "__W"]);
    let g_part = symbols.ident("__CORE");
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let ns_fiber = &paths.fiber;
    use proc_macro2::TokenStream;
    use quote::{format_ident, quote};
    let spec = source.spec;
    let schema = spec.route_plan.check_schema(paths, spec);
    let vis = &spec.vis;
    let api = &spec.name;
    let name = format_ident!("{}Inner", api);
    let core_id = format_ident!("{}Core", name);
    let state_ty = spec.state.ty();
    let generics = &spec.state_generics;
    let lives = &generics.lifetimes;
    let decls = &generics.parameters;
    let clauses = &generics.predicates;
    let routes = &spec.route_bounds;
    let tasks = exec.tasks();
    let fibers = exec.fibers().len();
    let h1 = surface.is_some();
    let (_, makers) = exec.producers();
    let storage_bounds = spec.request_bounds(paths, tasks.iter().map(|task| task.route.entry));
    let makes: Vec<TokenStream> = exec
        .fibers()
        .iter()
        .map(|pair| {
            let route = pair.0.route();
            quote! {
                <#route as #ns_fiber::manifold::runtime::TaskRoute<'d, #state_ty>>::invoke_task::<#l_env>
            }
        })
        .collect();
    let identity = &exec.identity;
    let fiber = &exec.fiber;
    let dflat = flat::build(paths, spec, exec, false);
    let qflat = flat::build(paths, spec, exec, true);
    let dty = &dflat.ty;
    let qty = &qflat.ty;
    let direct_quota = tasks
        .iter()
        .filter(|task| task.capacity().is_some())
        .count();
    let queued_quota = exec
        .fibers()
        .iter()
        .filter(|(task, _)| task.capacity().is_some())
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
    let prod_i = if fibers == 0 {
        TokenStream::new()
    } else {
        quote! { #f_makers: ( #( #makes, )* ), }
    };
    let store_f = if fibers == 0 {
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
    let fields = if tasks.is_empty() {
        TokenStream::new()
    } else {
        quote! {
            #store_f
            #quota_field
            #prod_f
            #ids_f
        }
    };
    let direct_fields = if tasks.is_empty() {
        TokenStream::new()
    } else {
        quote!(#prod_i #f_tasks: #v_tasks, #ids_mv #quota_move)
    };
    let queued_fields = if tasks.is_empty() {
        TokenStream::new()
    } else if fibers == 0 {
        quote!(#f_tasks: (), #quota_move)
    } else {
        quote!(#prod_i #f_tasks: #v_tasks, #ids_mv #quota_move)
    };
    let id_def = if !h1 {
        TokenStream::new()
    } else if tasks.is_empty() {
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
                #ns_fiber::dope_fiber::task::storage::fixed::Id<#g_brand, 'd, __TASK_ID>;
        }
    };
    let fdef = if fibers == 0 {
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
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::Id<#g_brand, 'd, __TASK_ID>;
        }
    };
    let h2_task = format_ident!("{}H2Task", api);
    let h2_task_def = (fibers != 0 && paths.h2().is_some()).then(|| quote! {
        #[repr(transparent)]
        #vis struct #h2_task<#g_brand, 'd, __TASK_ID: #ns_fiber::Identity> {
            index: #ns_fiber::dope_fiber::task::storage::fixed::schedule::ready::Global,
            brand: ::core::marker::PhantomData<
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::Id<#g_brand, 'd, __TASK_ID>,
            >,
        }
        impl<#g_brand, 'd, __TASK_ID: #ns_fiber::Identity> #h2_task<#g_brand, 'd, __TASK_ID> {
            fn new(id: #ns_fiber::dope_fiber::task::storage::fixed::schedule::Id<#g_brand, 'd, __TASK_ID>) -> Self {
                Self { index: id.position(), brand: ::core::marker::PhantomData }
            }
        }
    });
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
        ),
        None => h1::Extras::default(),
    };
    let h1::Extras {
        definitions: defs,
        core_fields: core_f,
        public_methods: methods,
        core_initializers: core_i,
    } = extras;
    let counts = flat::counts(paths, spec, exec, true);
    let empty_quota = (direct_quota != 0 && queued_quota == 0).then(|| quote!(let #v_quotas = [];));
    let bind = if fibers == 0 {
        quote!(#empty_quota)
    } else {
        quote! {
            let #v_tasks = #ns_fiber::o3::depot::capacity::Count::new(
                #v_config.capacity().min(u32::MAX as usize) as u32,
            );
            #counts
            #empty_quota
            let #v_tasks = #ns_fiber::dope_fiber::task::storage::fixed::schedule::Storage::try_owned(#v_tasks, #n_bind.owners())?;
            let #v_tasks = #ns_fiber::dope_fiber::task::storage::scope::Owned::new(#v_tasks, #v_brand);
        }
    };
    let [f_time, f_life, f_state] = ["timer", "lifecycle", "state"].map(local);
    let time_field = (fibers != 0).then(|| {
        quote! {
            #f_time: #ns_fiber::driver::schedule::clock::timer::Timer<'d>,
        }
    });
    let time_init = (fibers != 0).then(|| quote!(#f_time: #n_bind.timer(),));
    let [f_mark, f_core, f_stamp] = ["marker", "core", "stamp"].map(local);
    let v_state = generics.local("state");
    let ddefinition = &dflat.definition;
    let qdefinition = &qflat.definition;
    let brand = (!tasks.is_empty())
        .then(|| quote!(#v_brand: #ns_fiber::dope_fiber::task::storage::scope::Brand<#g_brand>,));
    let h3_id = symbols.ident("__H3_ID");
    let mut protocols = Vec::new();
    if let Some(h2) = paths.h2() {
        protocols.push((
            quote!(try_h2),
            quote!(
                #g_wire: #ns_fiber::dope::manifold::network::wire::Spec + #l_env,
                #g_id: #ns_fiber::Identity + 'd,
            ),
            quote!(#g_id),
            quote!(#g_wire),
            quote!(#h2::server::Target<'d, #g_id>),
            quote!(#h2::server::task::Application<'d, #g_id>),
        ));
    }
    if let Some(h3) = paths.h3() {
        protocols.push((
            quote!(try_h3),
            quote!(const #h3_id: ::core::primitive::u8,),
            quote!(#ns_fiber::dope::core::driver::route::KeyTag<#h3_id>),
            quote!(#ns_fiber::dope::manifold::network::wire::Identity),
            quote!(#h3::manifold::server::Handle<'d, #h3_id>),
            quote!(#h3::manifold::server::Application<'d, #h3_id>),
        ));
    }
    let constructors =
        protocols
            .into_iter()
            .map(|(method, native, id, wire, target, application)| {
                quote! {
                    #[inline(always)]
                    #vis fn #method<
                        #g_brand: #l_env,
                        #l_env,
                        #( #lives: #l_env, )*
                        'd: #l_env,
                        #( #decls, )*
                        #native
                    >(
                        #brand
                        #v_state: &#l_env #state_ty,
                        #v_config: #ns_fiber::Config,
                        #n_bind: #ns_fiber::dope::core::driver::Binding<'d>,
                    ) -> ::core::result::Result<
                        impl #application + #contract + #l_env,
                        #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::PrepareError,
                    >
                    where
                        #( #clauses, )* #( #routes )*
                    {
                        #schema
                        #bind
                        #ids_prep
                        ::core::result::Result::Ok(#name {
                            #f_core: #core_id {
                                #core_i
                                #queued_fields
                                #time_init
                                #f_state: #v_state,
                                #f_mark: ::core::marker::PhantomData::<(
                                    #id,
                                    #wire,
                                    #ns_fiber::manifold::runtime::Prepared<#target>,
                                    fn(&#g_brand ()) -> &#g_brand (),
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
        #ddefinition
        #qdefinition
        #id_def
        #fdef
        #h2_task_def
        #[#ns_fiber::pin_project::pin_project(!Unpin)]
        struct #core_id #core_def
        where
            #storage_bounds
        {
            #core_f
            #fields
            #time_field
            #f_state: &#l_env #state_ty,
            #f_mark: ::core::marker::PhantomData<
                (#g_id, #g_wire, #g_store, fn(&#g_brand ()) -> &#g_brand ()),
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

        #vis struct #api;

        impl #api {
            #methods
            #( #constructors )*
        }
    };
    (app, dflat, qflat)
}
