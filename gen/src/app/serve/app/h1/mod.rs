use crate::{
    app::{
        serve::{self, duplex, handle},
        spec::Driver,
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
    task_fields: &proc_macro2::TokenStream,
    entry: Option<&crate::app::inputs::Serving>,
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
    let ns_h1 = &paths.h1;
    let spec = source.spec;
    let inferred_state = spec.inferred_state();
    let v_makers = symbols.local("__makers");
    let vis = &spec.vis;
    let schema = spec.route_plan.check_schema(paths, spec);
    let state_ty = spec.state.ty();
    let construction = spec.constructor_generics();
    let lives = &construction.lifetimes;
    let decls = &construction.parameters;
    let values = &construction.arguments;
    let clauses = &construction.predicates;
    let method_lives = spec.declaration.is_none().then(|| quote!(#(#lives,)*));
    let method_types = spec.declaration.is_none().then(|| quote!(#(#decls,)*));
    let method_values = spec.declaration.is_none().then(|| quote!(#(#values,)*));
    let method_driver = (!(spec.declaration.is_some() && matches!(spec.driver, Driver::Present)))
        .then(|| quote!('d,));
    let routes = &spec.route_bounds;
    let (items, item_bounds) = exec.stream_bounds(paths, spec);
    let (futures, makers) = exec.producers();
    let makers = makers.collect::<Vec<_>>();
    let output_types = exec
        .outputs()
        .map(|inline| &inline.output)
        .collect::<Vec<_>>();
    let bound_types = exec
        .outputs()
        .map(|inline| &inline.bound)
        .collect::<Vec<_>>();
    let producer_params = inferred_state.then(|| {
        quote!(
            #(#futures,)* #(#makers,)* #(#output_types, #bound_types,)*
        )
    });
    let producer_arg =
        (inferred_state && !makers.is_empty()).then(|| quote!(#v_makers: (#(#makers,)*),));
    let branded = plan.has_tasks();
    let brand = branded.then(|| {
        quote!(
            #v_brand: #ns_fiber::o3::base::cell::region::Token<#ns_fiber::o3::base::cell::region::Identity<#g_brand>>,
        )
    });
    let counts = serve::flat::counts(paths, spec, exec, false);
    let startup = branded.then(|| quote! {
        let #v_tasks = #ns_fiber::o3::depot::capacity::Count::new(
            #v_config.capacity().min(u32::MAX as usize) as u32,
        );
        #counts
        let #v_tasks = #ns_fiber::dope::core::executor::task::storage::fixed::Slab::try_new_with_capacity(#v_tasks)
            .map_err(#ns_h1::server::listener::bind::Error::Allocation)?;
        let #v_tasks = #ns_fiber::dope::core::executor::task::storage::scope::Scope::new(#v_tasks, #v_brand);
    });
    let duplex = plan.duplex.state();
    let input = duplex.input_type(paths);
    let config = duplex.config(paths);
    let egress_bound = &plan.egress_bound;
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
            + #ns_h2::server::runtime::cleartext::Http1<
                #l_wire, 'd, #g_id, TransportTag = #tag,
            >
        }
    });
    let output_mode = (!inferred_state).then(|| quote!(
        EgressMode = #ns_fiber::dope::manifold::network::connection::egress::exec::Guaranteed<#egress_bound>,
    ));
    let ctor_out = quote! {
        ::core::result::Result<
            impl #ns_fiber::dope::manifold::network::listener::handler::Application<
                #l_wire, 'd, #g_id, Wire = #g_wire, Input = #input,
                Egress = #output,
                EgressTag = #tag,
                #output_mode
            >
            + #ns_core::duplex::Application<'d>
            #http1
            + use<#l_wire,#g_brand,#l_env,#g_clock,#(#lives,)*'d,
                #(#captures,)*#g_wire,#g_id,#g_d,#g_mode,#(#items,)* #producer_params>,
            #ns_h1::server::listener::bind::Error,
        >
    };
    let storage_bounds = &plan.state.bounds;
    let (task_bounds, producer_bounds) =
        exec.task_bounds(paths, spec, &quote!(()), &quote!(()), false);
    let invoke_bounds = spec.invoke_bounds(
        paths,
        spec.route_specs.iter(),
        &quote!(()),
        &quote!(()),
        true,
    );
    let producer_bounds = inferred_state.then(|| {
        let slab_bounds = &exec.slab_bounds;
        quote!(#producer_bounds #(#slab_bounds)*)
    });
    let bounds = quote! {
        'd: #l_wire + #l_env + #g_clock, #(#lives: #l_env,)*
        #invoke_bounds
        #storage_bounds
        #task_bounds
        #producer_bounds
        #(#clauses,)*
        #(#routes)*
        #(#item_bounds)*
        #state_ty: #ns_h1::server::listener::failure::Policy<#g_wire>,
        #g_d: #ns_h1::server::deadline::policies::Policy<'d,#g_id>,
        #g_mode: #ns_core::life::sequence::Mode<
            #ns_fiber::dope::manifold::network::listener::conn::Id<'d,#g_id>,
            TransportTag: 'd,
        > + #l_env,
    };
    let time_init = (!exec.fibers().is_empty()).then(|| quote!(#f_time: #n_bind.timer(),));
    let output_mark = if inferred_state {
        quote!(fn() -> (#(#output_types,)* #(#bound_types,)*),)
    } else {
        let inferred = output_types.iter().map(|_| quote!(_, _));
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
                #task_fields
                #time_init
                #f_state: #v_state,
                #f_mark: ::core::marker::PhantomData::<(
                    #g_id, #g_wire, #ns_fiber::manifold::runtime::Direct,
                    fn(&#g_brand ()) -> &#g_brand (),
                    #output_mark
                )>,
            },
            #f_life: #v_life,
            #f_stamp: #stamp,
        })
    };
    let methods = quote! {
        #vis fn try_new<
            #l_wire,#g_brand:#l_env,#l_env,#g_clock,#method_lives
            #method_driver #method_types
            #g_wire:#ns_fiber::dope::manifold::network::wire::Spec+'d,
            #g_id:#ns_fiber::Identity+#l_env,#g_d,#g_mode,#(#items,)* #producer_params
        >(
            #brand
            #v_state:&#l_env #state_ty,#v_config:#config,#v_mode:#g_mode,
            #n_bind:#ns_fiber::dope::core::driver::Binding<'d>,
            #n_until:#g_d,#n_clock:&#g_clock #ns_h1::server::date::Clock,
            #producer_arg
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
    let inferred = items.iter().map(|_| quote!(_)).collect::<Vec<_>>();
    let plan_method = quote! {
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
    let [g_prepare, g_startup, g_report] = symbols.idents(["__PREPARE", "__STARTUP", "__REPORT"]);
    let l_core = symbols.lifetime("__core");
    let [
        v_install,
        v_hash,
        v_watch,
        v_driver,
        v_prepared,
        v_wait,
        v_native,
        v_date,
        v_core,
        v_plan,
        v_head,
        v_session,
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
    let ns_driver = quote!(#ns_fiber::dope::core::driver);
    let ns_executor = quote!(#ns_fiber::dope::core::executor);
    let ns_listener = quote!(#ns_fiber::dope::manifold::network::listener);
    let build_error = quote!(#ns_fiber::dope::manifold::BuildError);
    let driven = quote!(::core::result::Result<
        ::core::ops::ControlFlow<
            #ns_listener::AcceptError, #ns_executor::Requested<#g_startup>,
        >,
        #ns_executor::drive::Error,
    >);
    let construct = |wire, deadline, driver, failure| {
        quote! {
            let #v_app = match Self::try_new::<#method_values #wire, #g_id, #deadline,
                #ns_core::life::mode::Disabled #(, #inferred)*>(
                #claim #v_state, #v_config, #ns_core::life::mode::Disabled,
                #v_prepared.binding((#driver).driver_ref()), #n_until, #n_clock,
            ) {
                ::core::result::Result::Ok(#v_app) => #v_app,
                ::core::result::Result::Err(#v_error) => {
                    let #v_error = #build_error::Factory(#v_error);
                    #failure
                }
            };
            let (#v_watch, #v_wait) = #v_watch.split();
            let #v_native = match #v_prepared.build(#v_app, #v_watch, #driver) {
                ::core::result::Result::Ok(#v_native) => #v_native,
                ::core::result::Result::Err(#v_error) => {
                    let #v_error = #build_error::Create(#v_error);
                    #failure
                }
            };
        }
    };
    let ns_provider = quote!(#ns_fiber::dope::core::client::provider);
    let ns_lending = quote!(#ns_fiber::dope::core::topology::lending);
    let ns_build = quote!(#ns_fiber::server::Build);
    let [
        v_context,
        v_provider,
        v_report,
        v_result,
        v_storage,
        v_port,
        v_pending,
        v_state_value,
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
    let make_native = |initial_plan: proc_macro2::TokenStream,
                       context: proc_macro2::TokenStream,
                       provider: proc_macro2::TokenStream,
                       initial_config: proc_macro2::TokenStream,
                       report: proc_macro2::TokenStream| {
        let makers = super::produces(
            paths,
            spec,
            exec,
            &quote!(()),
            &quote!(()),
            &syn::parse_quote!('_),
            Some(&quote!(&#v_state_value)),
            false,
        );
        let makers = (!exec.fibers().is_empty()).then(|| quote!(#makers,));
        quote!({
            let #v_plan = #initial_plan;
            let #v_context = #context;
            let #v_provider = #provider;
            let #v_config = #initial_config;
            let mut #v_report = #report;
            let #v_plan = #v_plan #select;
            let #v_result = #ns_fiber::server::provider(
                #v_plan, #v_context, #v_provider, #v_config,
                |(#v_provider, #v_plan, #n_clock, #v_config), _, #v_core| {
                    let mut #v_storage = ::core::default::Default::default();
                    let (#v_port, #v_pending) = #ns_provider::Setup::prepare(
                        #v_provider, &mut #v_storage, &mut #v_core.driver(),
                    ).map_err(|#v_error| #ns_lending::Error::Build(
                        #ns_build::Wire(#ns_provider::Build::Prepare(#v_error)),
                    ))?;
                    let #v_native = #ns_provider::Bind::bind(
                        &#v_port, #v_pending, &mut #v_core.driver(),
                    ).map_err(|#v_error| #ns_lending::Error::Build(
                        #ns_build::Wire(#ns_provider::Build::Native(#v_error)),
                    ))?;
                    let mut #v_watch = #ns_listener::Watch::new();
                    let (#v_result, ()) = #v_core.with_provider(#v_native, |#v_core, #v_head| {
                        let #v_state_value = #v_head.root_client();
                        let #v_output = #ns_fiber::o3::base::cell::region::Token::scope(|#token| {
                            let (#v_prepared, #n_until) = match #v_plan.prepare_in(
                                #ns_fiber::dope::manifold::network::wire::Identity, &#n_clock, &mut #v_core.driver(),
                            ) {
                                ::core::result::Result::Ok(#v_prepared) => #v_prepared,
                                ::core::result::Result::Err(#v_error) => {
                                    return #v_core.reject(#v_head, #build_error::Create(#v_error));
                                }
                            };
                            let mut #v_session = match #v_core.admit(#v_head, ::core::option::Option::None) {
                                ::core::result::Result::Ok(#v_session) => #v_session,
                                ::core::result::Result::Err(#v_error) => return #v_error,
                            };
                            let #v_driver = #v_session.driver();
                            let #v_app = match #api::try_new(
                                #claim &#v_state_value, #v_config, #ns_core::life::mode::Disabled,
                                #v_prepared.binding(#v_driver.driver_ref()), #n_until, &#n_clock,
                                #makers
                            ) {
                                ::core::result::Result::Ok(#v_app) => #v_app,
                                ::core::result::Result::Err(#v_error) => {
                                    return #v_session.reject(#build_error::Factory(#v_error));
                                }
                            };
                            let (#v_watch, #v_wait) = #v_watch.split();
                            let #v_native = match #v_prepared.build(#v_app, #v_watch, #v_driver) {
                                ::core::result::Result::Ok(#v_native) => #v_native,
                                ::core::result::Result::Err(#v_error) => {
                                    return #v_session.reject(#build_error::Create(#v_error));
                                }
                            };
                            #v_session.drive_until(#v_native, #v_wait)
                        });
                        (#v_output, ())
                    });
                    let #v_result = match #v_result {
                        ::core::result::Result::Ok(#v_output) => ::core::result::Result::Ok(#v_output),
                        ::core::result::Result::Err(#ns_lending::Error::Build(#v_error)) => {
                            return ::core::result::Result::Err(
                                #ns_lending::Error::Build(#ns_build::Listener(#v_error)),
                            );
                        }
                        ::core::result::Result::Err(#ns_lending::Error::Run(#v_error)) => {
                            ::core::result::Result::Err(#v_error)
                        }
                    };
                    #v_watch.finish(#v_result).map_err(#ns_lending::Error::Run)
                },
                &mut #v_report,
            );
            (#v_result, #v_report)
        })
    };
    let native = entry
        .map(|input| {
            let crate::app::inputs::Serving {
                plan,
                context,
                provider,
                config,
                report,
                ..
            } = input;
            make_native(
                quote!(#plan),
                quote!(#context),
                quote!(#provider),
                quote!(#config),
                quote!(#report),
            )
        })
        .unwrap_or_default();
    let runs = if let Some((provider_ty, declarations)) = &spec.setup {
        let lives = &declarations.lifetimes;
        let parameters = &declarations.parameters;
        let predicates = &declarations.predicates;
        let context = symbols.ident("__CONTEXT");
        let body = make_native(
            quote!(#v_plan),
            quote!(#v_context),
            quote!(#v_provider),
            quote!(#v_config),
            quote!(#v_report),
        );
        quote! {
            impl #api {
                #vis fn serve_observed<
                    #(#lives,)* #(#parameters,)* #g_id, #g_date, #profile, #context, #g_report,
                >(
                    #v_plan: #ns_h1::server::run::Plan<#g_id, #g_date, #profile>,
                    #v_context: #context,
                    #v_provider: #provider_ty,
                    #v_config: #config,
                    #v_report: #g_report,
                ) -> (
                    ::core::result::Result<
                        #ns_executor::Requested<#context::Shutdown>,
                        #ns_fiber::server::Error<
                            (#provider_ty,
                             #ns_h1::server::run::Plan<#g_id, #g_date, #profile, #input>,
                             #ns_h1::server::date::Clock, #config),
                            #ns_provider::SetupError<#provider_ty>,
                            #context::Shutdown,
                        >,
                    >,
                    #g_report,
                )
                where #(#predicates,)*
                    #provider_ty: #ns_provider::Setup,
                    #g_id: #ns_fiber::Identity,
                    #g_date: #ns_fiber::Identity,
                    #profile: #ns_driver::settings::Profile + #ns_fiber::dope::manifold::timing::Policy,
                    #context: #ns_executor::Build,
                    #g_report: #ns_fiber::dope::core::io::Report,
                { #body }
            }
        }
    } else if matches!(spec.driver, Driver::Absent) {
        let (state_ty, declared) = spec
            .declaration
            .as_ref()
            .map_or((state_ty, construction), |value| {
                (&value.state, &value.generics)
            });
        let lives = &declared.lifetimes;
        let decls = &declared.parameters;
        let clauses = &declared.predicates;
        let arguments = declared.application();
        let api = quote!(#api #arguments);
        let construct = construct(
            quote!(#g_wire),
            quote!(#g_d),
            quote!(&mut #v_driver),
            quote!(return ::core::result::Result::Err(#v_error);),
        );
        quote! {
            impl<#(#lives,)* #(#decls,)*> #ns_fiber::server::Serve<#state_ty> for #api
            where #(#clauses,)*
            {
                #plan_method
                fn run<#l_env, #l_wire, #g_clock, #l_core: 'd,
                    'd: #l_wire + #l_env + #g_clock, #g_wire, #g_id, #g_date,
                    #profile, #g_prepare, #g_d, #g_startup, #g_report>(
                    #v_state: &#l_env #state_ty, #v_config: Self::Config,
                    #v_install: #ns_listener::Install<#l_wire, #g_id,
                        #ns_fiber::dope::manifold::app::env::Bundle<
                            #ns_fiber::dope::net::tcp::Tcp, #g_wire, #profile>,
                        #g_prepare>,
                    #v_hash: #ns_fiber::dope::runtime::random::HashState<'d>,
                    #n_until: #g_d, #n_clock: &#g_clock #ns_h1::server::date::Clock,
                    #v_watch: &mut #ns_listener::Watch<'d>,
                    #v_core: &mut #ns_driver::life::Core<#l_core, 'd, #g_startup, #g_report>,
                ) -> ::core::result::Result<
                    #ns_executor::session::Result<#driven, #g_startup::Error>,
                    #build_error<#ns_h1::server::listener::bind::Error>,
                >
                where #g_wire: #ns_fiber::dope::manifold::network::wire::Spec + 'd,
                    #g_id: #ns_fiber::Identity + 'd, #g_date: #ns_fiber::Identity,
                    #profile: #ns_driver::settings::Profile + #ns_fiber::dope::manifold::timing::Policy,
                    #g_prepare: #ns_fiber::dope::manifold::network::connection::pool::change::Prepare<
                        #l_wire, 'd, #g_id, #g_wire>,
                    #g_d: #ns_h1::server::deadline::policies::Policy<'d, #g_id>,
                    #g_startup: #ns_executor::Startup,
                    #g_report: #ns_fiber::dope::core::io::Report,
                    #state_ty: #ns_h1::server::listener::failure::Policy<#g_wire>,
                {
                    #ns_fiber::o3::base::cell::region::Token::scope(|#token| {
                        let mut #v_driver = #v_core.driver();
                        let #v_prepared = #v_install.prepare(#v_hash, &mut #v_driver)
                            .map_err(#build_error::Create)?;
                        #construct
                        let #v_date = #ns_fiber::dope::manifold::timing::interval::Interval::<#g_date>
                            ::every_second(&mut #v_driver).map_err(#build_error::Create)?;
                        let #v_native = #ns_h1::server::run::Root::new(#v_native, #n_clock, #v_date);
                        ::core::result::Result::Ok(
                            #v_core.with_app(#v_native, |#v_app| #v_app.drive_until(#v_wait)),
                        )
                    })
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
