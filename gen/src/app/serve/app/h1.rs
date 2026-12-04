use crate::{
    app::{
        inputs::Serving,
        serve::{self, app, duplex, flat, handle},
        spec::{Driver, State},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

#[derive(Default)]
pub(super) struct Extras {
    pub definitions: proc_macro2::TokenStream,
    pub core_fields: proc_macro2::TokenStream,
    pub public_methods: proc_macro2::TokenStream,
    pub core_initializers: proc_macro2::TokenStream,
    pub entry: proc_macro2::TokenStream,
}

pub(super) fn extras<'source, 'spec>(
    paths: &Paths,
    plan: &handle::H1Plan<'source, 'spec>,
    source: &'source serve::ProtocolPlan<'spec>,
    exec: &serve::Execution<'source, 'spec>,
    core: &syn::Ident,
    inner: &syn::Ident,
    prep: &proc_macro2::TokenStream,
    task_f: &proc_macro2::TokenStream,
    entry: Option<&Serving>,
) -> Extras {
    use quote::quote;
    let [f_gzip, f_time, f_life, f_state, f_mark, f_core, f_stamp] = [
        "gzip",
        "timer",
        "lifecycle",
        "state",
        "marker",
        "core",
        "stamp",
    ]
    .map(local);
    let symbols = &source.spec.state_generics;
    let [
        n_bind,
        n_clock,
        n_until,
        v_brand,
        v_config,
        v_gzip,
        v_life,
        v_mode,
        v_retain,
        v_state,
        v_tasks,
    ] = symbols.locals([
        "__binding",
        "__clock",
        "__deadline",
        "brand",
        "config",
        "gzip",
        "lifecycle",
        "mode",
        "retention",
        "state",
        "tasks",
    ]);
    let [l_wire, l_env, g_brand, g_clock] = symbols.lives(["__w", "env", "brand", "clock"]);
    let [g_date, g_d, g_mode, g_id, g_store, g_wire] =
        symbols.idents(["__DATE", "__D", "__MODE", "__ID", "__P", "__W"]);
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let ns_fiber = &paths.fiber;
    let report_b = quote!(#ns_fiber::dope::core::dope_sys::io::reactor::event::Report<Event =
        <#ns_fiber::dope::core::driver::retained::flight::Arena as #ns_fiber::dope::core::dope_sys::table::token::host::raw::Drain>::Reported
    >);
    let ns_h1 = &paths.h1;
    let spec = source.spec;
    let infer = spec.is_inferred();
    let v_makers = symbols.local("__makers");
    let vis = &spec.vis;
    let schema = spec.route_plan.check_schema(paths, spec);
    let state_ty = spec.state.ty();
    let ctor = spec.constructors();
    let lives = &ctor.lifetimes;
    let decls = &ctor.parameters;
    let values = &ctor.arguments;
    let clauses = &ctor.predicates;
    let fn_lives = (!matches!(spec.state, State::Declared { .. })).then(|| quote!(#(#lives,)*));
    let fn_types = (!matches!(spec.state, State::Declared { .. })).then(|| quote!(#(#decls,)*));
    let fn_vals = (!matches!(spec.state, State::Declared { .. })).then(|| quote!(#(#values,)*));
    let fn_drv = (!(matches!(spec.state, State::Declared { .. })
        && matches!(spec.driver, Driver::Present)))
    .then(|| quote!('d,));
    let routes = &spec.route_bounds;
    let item_b = exec.stream_reqs(paths, spec);
    let (futures, makers) = exec.producers();
    let makers = makers.collect::<Vec<_>>();
    let out_ty = exec
        .outputs()
        .map(|inline| &inline.output)
        .collect::<Vec<_>>();
    let bound_ty = exec
        .outputs()
        .map(|inline| &inline.bound)
        .collect::<Vec<_>>();
    let prod_p = infer.then(|| {
        quote!(
            #(#futures,)* #(#makers,)* #(#out_ty, #bound_ty,)*
        )
    });
    let prod_arg = (infer && !makers.is_empty()).then(|| quote!(#v_makers: (#(#makers,)*),));
    let branded = plan.has_tasks();
    let brand = branded.then(|| {
        quote!(
            #v_brand: #ns_fiber::o3::base::cell::region::Token<#ns_fiber::o3::base::cell::region::Identity<#g_brand>>,
        )
    });
    let counts = flat::counts(paths, spec, exec, false);
    let startup = branded.then(|| quote! {
        let #v_tasks = #ns_fiber::o3::depot::capacity::Count::new(
            #v_config.capacity().min(u32::MAX as usize) as u32,
        );
        #counts
        let #v_tasks = #ns_fiber::dope::core::executor::task::storage::fixed::Slab::try_with(#v_tasks)
            .map_err(#ns_h1::server::listener::bind::Error::Allocation)?;
        let #v_tasks = #ns_fiber::dope::core::executor::task::storage::Scope::new(#v_tasks, #v_brand);
    });
    let duplex = plan.source.duplex.state();
    let input = duplex.input_type(paths);
    let config = duplex.config(paths);
    let egress = &plan.egress_bound;
    let output = plan.output(paths);
    let (unpack, retained) = match duplex {
        duplex::State::Disabled => (quote!(), quote!(())),
        duplex::State::Enabled => (
            quote!(let (#v_config, #v_retain) = #v_config.into_parts();),
            quote!(#v_retain),
        ),
    };
    let stamp = duplex.stamp(
        quote!(#n_clock),
        retained,
        plan.upgrade.then(|| quote!(::std::vec::Vec::new())),
    );
    let (fields, init, owned, gzip) = if source
        .entries
        .iter()
        .any(|route| matches!(route.mode, serve::Mode::Sync))
    {
        let coding = plan.compression(paths);
        (
            quote!(#f_gzip: <#g_store as #ns_fiber::manifold::runtime::Storage>::Protocol<#coding>,),
            quote!(#f_gzip: (),),
            quote!(#f_gzip: #v_gzip,),
            quote! {
                let #v_gzip = <#coding as #ns_http::payload::compress::Compression>::try_new()
                    .map_err(#ns_h1::server::listener::bind::Error::Allocation)?;
            },
        )
    } else {
        Default::default()
    };
    let captures = decls
        .iter()
        .filter_map(|param| match param {
            syn::GenericParam::Type(param) => Some(&param.ident),
            syn::GenericParam::Const(param) => Some(&param.ident),
            syn::GenericParam::Lifetime(_) => None,
        })
        .collect::<Vec<_>>();
    let tag = quote!(
        <#g_mode as #ns_core::life::sequence::Mode<
            #ns_fiber::dope::manifold::network::listener::conn::Id<'d,#g_id>
        >>::TransportTag
    );
    let http1 = plan.cleartext.map(|ns_h2| {
        quote! {
            + #ns_h2::server::runtime::app::Http1<
                #l_wire, 'd, #g_id, TransportTag = #tag,
            >
        }
    });
    let out_mode = (!infer).then(|| quote!(
        EgressMode = #ns_fiber::dope::manifold::network::conn::egress::exec::Guaranteed<#egress>,
    ));
    let ctor_out = quote! {
        ::core::result::Result<
            impl #ns_fiber::dope::manifold::network::listener::handler::Application<
                #l_wire, 'd, #g_id, Wire = #g_wire, Input = #input,
                Egress = #output,
                EgressTag = #tag,
                #out_mode
            >
            + #ns_core::duplex::Application<'d>
            #http1
            + use<#l_wire,#g_brand,#l_env,#g_clock,#(#lives,)*'d,
                #(#captures,)*#g_wire,#g_id,#g_d,#g_mode, #prod_p>,
            #ns_h1::server::listener::bind::Error,
        >
    };
    let store_b = &plan.state.bounds;
    let (task_b, prod_b) = exec.task_bounds(paths, spec, &quote!(()), &quote!(()));
    let invoke_b = spec.invocations(
        paths,
        spec.route_specs.iter(),
        &quote!(()),
        &quote!(()),
        true,
    );
    let prod_b = infer.then(|| {
        let slab_b = &exec.slab_bounds;
        quote!(#prod_b #(#slab_b)*)
    });
    let bounds = quote! {
        'd: #l_wire + #l_env + #g_clock, #(#lives: #l_env,)*
        #invoke_b
        #store_b
        #task_b
        #prod_b
        #(#clauses,)*
        #(#routes)*
        #(#item_b)*
        #state_ty: #ns_h1::server::listener::failure::Policy<#g_wire>,
        #g_d: #ns_h1::server::deadline::policies::Policy<'d,#g_id>,
        #g_mode: #ns_core::life::sequence::Mode<
            #ns_fiber::dope::manifold::network::listener::conn::Id<'d,#g_id>,
            TransportTag: 'd,
        > + #l_env,
    };
    let time_i = (!exec.fibers().is_empty()).then(|| quote!(#f_time: #n_bind.timer(),));
    let out_mark = if infer {
        quote!(fn() -> (#(#out_ty,)* #(#bound_ty,)*),)
    } else {
        let inferred = out_ty.iter().map(|_| quote!(_, _));
        quote!(fn() -> (#(#inferred,)*),)
    };
    let create = quote! {
        #schema
        #unpack
        #startup
        #prep
        let #v_life = #ns_h1::server::deadline::policies::Policy::bind(
            #n_until, #v_mode, #n_bind.owners(),
        ).map_err(#ns_h1::server::listener::bind::Error::Deadline)?;
        #gzip
        ::core::result::Result::Ok(#inner {
            #f_core: #core {
                #owned
                #task_f
                #time_i
                #f_state: #v_state,
                #f_mark: ::core::marker::PhantomData::<(
                    #g_id, #g_wire, #ns_fiber::manifold::runtime::Direct,
                    fn(&#g_brand ()) -> &#g_brand (),
                    #out_mark
                )>,
            },
            #f_life: #v_life,
            #f_stamp: #stamp,
        })
    };
    let methods = quote! {
        #vis fn try_new<
            #l_wire,#g_brand:#l_env,#l_env,#g_clock,#fn_lives
            #fn_drv #fn_types
            #g_wire:#ns_fiber::dope::manifold::network::wire::Spec+'d,
            #g_id:#ns_fiber::Identity+#l_env,#g_d,#g_mode, #prod_p
        >(
            #brand
            #v_state:&#l_env #state_ty,#v_config:#config,#v_mode:#g_mode,
            #n_bind:#ns_fiber::dope::core::driver::Binding<'d>,
            #n_until:#g_d,#n_clock:&#g_clock #ns_h1::server::date::Clock,
            #prod_arg
        )->#ctor_out
        where #bounds
        { #create }
    };
    let api = &spec.name;
    let server = symbols.local("server");
    let profile = symbols.ident("__PROFILE");
    let select = matches!(duplex, duplex::State::Enabled).then(|| quote!(.gated_scoped()));
    let claim = branded.then(|| quote!(#v_brand,));
    let token = if branded { quote!(#v_brand) } else { quote!(_) };
    let plan_fn = quote! {
        type Config = #config;
        type Input = #input;
        fn plan<#g_id: #ns_fiber::Identity, #g_date: #ns_fiber::Identity,
            #profile: #ns_fiber::dope::core::driver::settings::Profile
                + #ns_fiber::dope::manifold::timing::Policy>(
            #server: #ns_h1::server::run::Plan<#g_id, #g_date, #profile>,
        ) -> #ns_h1::server::run::Plan<#g_id, #g_date, #profile, Self::Input> {
            #server #select
        }
    };
    let [g_prep, g_start, g_report] = symbols.idents(["__PREPARE", "__STARTUP", "__REPORT"]);
    let l_core = symbols.lifetime("__core");
    let [
        v_inst,
        v_hash,
        v_watch,
        v_driver,
        v_prep,
        v_wait,
        v_native,
        v_date,
        v_core,
        v_plan,
        v_head,
        v_sess,
        v_error,
        v_app,
    ] = symbols.locals([
        "__install",
        "__hash",
        "__watch",
        "__driver",
        "__prepared",
        "__wait",
        "__native",
        "__date",
        "__core",
        "__plan",
        "__head",
        "__session",
        "__error",
        "__app",
    ]);
    let ns_drive = quote!(#ns_fiber::dope::core::driver);
    let ns_exec = quote!(#ns_fiber::dope::core::executor);
    let ns_list = quote!(#ns_fiber::dope::manifold::network::listener);
    let build_e = quote!(#ns_fiber::dope::manifold::BuildError);
    let build = |wire, deadline, driver, failure| {
        quote! {
            let #v_app = match Self::try_new::<#fn_vals #wire, #g_id, #deadline,
                #ns_core::life::mode::Disabled>(
                #claim #v_state, #v_config, #ns_core::life::mode::Disabled,
                #v_prep.binding((#driver).driver_ref()), #n_until, #n_clock,
            ) {
                ::core::result::Result::Ok(#v_app) => #v_app,
                ::core::result::Result::Err(#v_error) => {
                    let #v_error = #build_e::Factory(#v_error);
                    #failure
                }
            };
            let (#v_watch, #v_wait) = #v_watch.split();
            let #v_native = match #v_prep.build(#v_app, #v_watch, #driver) {
                ::core::result::Result::Ok(#v_native) => #v_native,
                ::core::result::Result::Err(#v_error) => {
                    let #v_error = #build_e::Create(#v_error);
                    #failure
                }
            };
        }
    };
    let ns_prov = quote!(#ns_fiber::dope::core::client::provider);
    let ns_lend = quote!(#ns_fiber::dope::core::topology::lending);
    let ns_build = quote!(#ns_fiber::server::Build);
    let l_serve = symbols.lifetime("__serve");
    let g_error = symbols.ident("__E");
    let v_wire = symbols.local("__wire");
    let v_layout = symbols.local("__layout");
    let [
        v_ctx,
        v_prov,
        v_report,
        v_result,
        v_store,
        v_port,
        v_pend,
        v_value,
        v_output,
    ] = symbols.locals([
        "__context",
        "__provider",
        "__report",
        "__result",
        "__storage",
        "__port",
        "__pending",
        "__state_value",
        "__output",
    ]);
    let lower = |plan_v: proc_macro2::TokenStream,
                 context: proc_macro2::TokenStream,
                 provider: proc_macro2::TokenStream,
                 config_v: proc_macro2::TokenStream,
                 report: proc_macro2::TokenStream| {
        let makers = app::produces(
            paths,
            spec,
            exec,
            &quote!(()),
            &quote!(()),
            &syn::parse_quote!('_),
            Some(&quote!(&#v_value)),
        );
        let makers = (!exec.fibers().is_empty()).then(|| quote!(#makers,));
        quote!({
            let #v_plan = (#plan_v) #select;
            let #v_ctx = #context;
            let #v_prov = #provider;
            let #v_config = #config_v;
            let #v_report = #report;
            #l_serve: {
                let #n_clock = match #ns_h1::server::date::Clock::new() {
                    ::core::result::Result::Ok(#n_clock) => #n_clock,
                    ::core::result::Result::Err(#v_error) => {
                        break #l_serve ::core::result::Result::Err(#ns_prov::Error::build(
                            #ns_build::Prepare(#ns_fiber::dope::core::BranchError::First(
                                #ns_h1::server::run::prepare::Error::Date(#v_error),
                            )),
                        ));
                    }
                };
                let #v_layout = match #ns_drive::settings::claim::Needs::from_tree(
                    &(&#v_prov, &#v_plan),
                ).and_then(|#v_layout| #v_layout.apply_to(#v_plan.config())) {
                    ::core::result::Result::Ok(#v_layout) => #v_layout,
                    ::core::result::Result::Err(#v_error) => {
                        break #l_serve ::core::result::Result::Err(#ns_prov::Error::build(
                            #ns_build::Prepare(#ns_fiber::dope::core::BranchError::Second(#v_error)),
                        ));
                    }
                };
                let #v_native = match #ns_exec::Build::try_build(#v_ctx, #v_layout) {
                    ::core::result::Result::Ok(#v_native) => #v_native,
                    ::core::result::Result::Err(#v_error) => {
                        break #l_serve ::core::result::Result::Err(#ns_prov::Error::Create {
                            operation: (#v_prov, #v_plan, #n_clock, #v_config),
                            cause: #v_error,
                        });
                    }
                };
                #ns_prov::Error::completed(#v_native.run(
                    (), (#v_prov, #v_plan, #n_clock, #v_config),
                    |(#v_prov, #v_plan, #n_clock, #v_config), _, #v_core| {
                        let mut #v_store = ::core::default::Default::default();
                        let (#v_port, #v_pend) = #ns_prov::Setup::prepare(
                            #v_prov, &mut #v_store, &mut #v_core.driver(),
                        ).map_err(|#v_error| #ns_lend::Error::Build(
                            #ns_build::Wire(#ns_prov::Build::Prepare(#v_error)),
                        ))?;
                        let #v_native = #ns_prov::Bind::bind(
                            &#v_port, #v_pend, &mut #v_core.driver(),
                        ).map_err(|#v_error| #ns_lend::Error::Build(
                            #ns_build::Wire(#ns_prov::Build::Native(#v_error)),
                        ))?;
                        let mut #v_watch = #ns_list::Watch::new();
                        let (#v_result, ()) = #ns_exec::session::Session::lend(#v_core, #v_native, |#v_core, #v_head| {
                            let #v_value = #v_head.root_client();
                            let #v_output = #ns_fiber::o3::base::cell::region::Token::scope(|#token| {
                                let (#v_prep, #n_until) = match #v_plan.prepare_in(
                                    #ns_fiber::dope::manifold::network::wire::Identity, &#n_clock, &mut #v_core.driver(),
                                ) {
                                    ::core::result::Result::Ok(#v_prep) => #v_prep,
                                    ::core::result::Result::Err(#v_error) => {
                                        return #ns_exec::session::Completed::reject(#v_core, #v_head, #build_e::Create(#v_error));
                                    }
                                };
                                let mut #v_sess = match #ns_exec::session::Session::admit(#v_core, #v_head, ::core::option::Option::None) {
                                    ::core::result::Result::Ok(#v_sess) => #v_sess,
                                    ::core::result::Result::Err(#v_error) => return #v_error,
                                };
                                let #v_driver = #v_sess.driver();
                                let #v_app = match #api::try_new(
                                    #claim &#v_value, #v_config, #ns_core::life::mode::Disabled,
                                    #v_prep.binding(#v_driver.driver_ref()), #n_until, &#n_clock,
                                    #makers
                                ) {
                                    ::core::result::Result::Ok(#v_app) => #v_app,
                                    ::core::result::Result::Err(#v_error) => {
                                        return #v_sess.reject(#build_e::Factory(#v_error));
                                    }
                                };
                                let (#v_watch, #v_wait) = #v_watch.split();
                                let #v_native = match #v_prep.build(#v_app, #v_watch, #v_driver) {
                                    ::core::result::Result::Ok(#v_native) => #v_native,
                                    ::core::result::Result::Err(#v_error) => {
                                        return #v_sess.reject(#build_e::Create(#v_error));
                                    }
                                };
                                #v_sess.drive_until(#v_native, #v_wait)
                            });
                            (#v_output, ())
                        });
                        let #v_result = match #v_result {
                            ::core::result::Result::Ok(#v_output) => ::core::result::Result::Ok(#v_output),
                            ::core::result::Result::Err(#ns_lend::Error::Build(#v_error)) => {
                                return ::core::result::Result::Err(
                                    #ns_lend::Error::Build(#ns_build::Listener(#v_error)),
                                );
                            }
                            ::core::result::Result::Err(#ns_lend::Error::Run(#v_error)) => {
                                ::core::result::Result::Err(#v_error)
                            }
                        };
                        #v_watch.finish(#v_result).map_err(#ns_lend::Error::Run)
                    },
                    #v_report,
                ))
            }
        })
    };
    let native = entry
        .map(|input| {
            let Serving {
                plan,
                context,
                provider,
                config,
                report,
                ..
            } = input;
            lower(
                quote!(#plan),
                quote!(#context),
                quote!(#provider),
                quote!(#config),
                quote!(#report),
            )
        })
        .unwrap_or_default();
    let runs = if let State::Setup {
        source: provider,
        generics: family,
        ..
    } = &spec.state
    {
        let lives = &family.lifetimes;
        let params = &family.parameters;
        let preds = &family.predicates;
        let context = symbols.ident("__CONTEXT");
        let body = lower(
            quote!(#v_plan),
            quote!(#v_ctx),
            quote!(#v_prov),
            quote!(#v_config),
            quote!(#v_report),
        );
        quote! {
            impl #api {
                #vis fn serve<
                    #(#lives,)* #(#params,)* #g_id, #g_date, #profile, #context, #g_report,
                >(
                    #v_plan: #ns_h1::server::run::Plan<#g_id, #g_date, #profile>,
                    #v_ctx: #context,
                    #v_prov: #provider,
                    #v_config: #config,
                    #v_report: &mut #g_report,
                ) -> ::core::result::Result<
                    #ns_exec::Requested<#context::Shutdown>,
                    #ns_prov::Error<
                        (#provider,
                         #ns_h1::server::run::Plan<#g_id, #g_date, #profile, #input>,
                         #ns_h1::server::date::Clock, #config),
                        #ns_build<#ns_prov::Build<
                            <#provider as #ns_prov::Setup>::Error,
                            <#provider as #ns_prov::Setup>::NativeError,
                        >>,
                        #ns_exec::Requested<#context::Shutdown>,
                        #ns_list::ExecutionError,
                        #context::Shutdown,
                    >,
                >
                where #(#preds,)*
                    #provider: #ns_prov::Setup,
                    #g_id: #ns_fiber::Identity,
                    #g_date: #ns_fiber::Identity,
                    #profile: #ns_drive::settings::Profile + #ns_fiber::dope::manifold::timing::Policy,
                    #context: #ns_exec::Build,
                    #g_report: #report_b,
                { #body }
            }
        }
    } else if matches!(spec.driver, Driver::Absent) {
        let (state_ty, declared) = match &spec.state {
            State::Declared {
                state, generics, ..
            } => (state, generics),
            _ => (state_ty, ctor),
        };
        let lives = &declared.lifetimes;
        let decls = &declared.parameters;
        let clauses = &declared.predicates;
        let args = declared.application();
        let api = quote!(#api #args);
        let build = build(
            quote!(#g_wire),
            quote!(#g_d),
            quote!(&mut #v_driver),
            quote!(return ::core::result::Result::Err(#v_error);),
        );
        quote! {
            impl<#(#lives,)* #(#decls,)*> #ns_fiber::server::Serve<#state_ty> for #api
            where #(#clauses,)*
            {
                #plan_fn
                fn run<#l_env, #l_wire, #g_clock, #l_core: 'd,
                    'd: #l_wire + #l_env + #g_clock, #g_wire, #g_id, #g_date,
                    #profile, #g_prep, #g_d, #g_start, #g_report, #g_error>(
                    #v_state: &#l_env #state_ty, #v_config: Self::Config,
                    #v_plan: #ns_h1::server::run::Plan<#g_id, #g_date, #profile, Self::Input, #g_d>,
                    #v_wire: #g_prep, #n_clock: &#g_clock #ns_h1::server::date::Clock,
                    #v_core: &mut #ns_drive::life::Core<#l_core, 'd, #g_start, #g_report>,
                ) -> ::core::result::Result<
                    ::core::result::Result<#ns_exec::Requested<#g_start>, #ns_list::ExecutionError>,
                    #ns_lend::Error<
                        #ns_build<#g_error>,
                        ::core::result::Result<#ns_exec::Requested<#g_start>, #ns_list::ExecutionError>,
                        #g_start::Error,
                    >,
                >
                where #g_wire: #ns_fiber::dope::manifold::network::wire::Spec + 'd,
                    #g_id: #ns_fiber::Identity + 'd, #g_date: #ns_fiber::Identity,
                    #profile: #ns_drive::settings::Profile + #ns_fiber::dope::manifold::timing::Policy,
                    #g_prep: #ns_fiber::dope::manifold::network::conn::pool::change::Prepare<
                        #l_wire, 'd, #g_id, #g_wire>,
                    #g_d: #ns_h1::server::deadline::policies::Policy<'d, #g_id>,
                    #g_start: #ns_exec::Startup,
                    #g_report: #report_b,
                    #state_ty: #ns_h1::server::listener::failure::Policy<#g_wire>,
                {
                    let (#v_inst, #n_until) = #v_plan.into_install::<#g_wire, _>(#v_wire);
                    let mut #v_watch = #ns_list::Watch::new();
                    let #v_hash = #ns_fiber::dope::runtime::random::HashState::new(
                        &#v_core.driver(), #ns_list::Domain::for_listener(
                            <#g_id as #ns_drive::route::App>::ID.raw(),
                        ),
                    );
                    let #v_result = #ns_fiber::o3::base::cell::region::Token::scope(|#token| {
                        let mut #v_driver = #v_core.driver();
                        let #v_prep = #v_inst.prepare(#v_hash, &mut #v_driver)
                            .map_err(#build_e::Create)?;
                        #build
                        let #v_date = #ns_fiber::dope::manifold::timing::interval::Interval::<#g_date>
                            ::every_second(&mut #v_driver).map_err(#build_e::Create)?;
                        let #v_native = #ns_h1::server::run::Root::new(#v_native, #n_clock, #v_date);
                        ::core::result::Result::Ok(
                            #ns_exec::session::Session::run(#v_core, #v_native, |#v_app| #v_app.drive_until(#v_wait)),
                        )
                    }).map_err(|#v_error| #ns_lend::Error::Build(#ns_build::Listener(#v_error)))?;
                    #v_watch.finish(#v_result).map_err(#ns_lend::Error::Run)
                }
            }
        }
    } else {
        quote!()
    };
    Extras {
        definitions: quote!(#runs),
        core_fields: fields,
        public_methods: methods,
        core_initializers: init,
        entry: native,
    }
}
