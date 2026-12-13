use proc_macro2::TokenStream;
use quote::{ToTokens, quote};

use crate::{
    app::{
        inputs::Serving,
        serve::{self, app, duplex, handle::H1Plan},
        spec::{Driver, State},
    },
    runtime::paths::Paths,
};

pub(super) fn build(
    paths: &Paths,
    plan: &H1Plan<'_, '_>,
    exec: &serve::Execution<'_, '_>,
    config: &TokenStream,
    input: &TokenStream,
    entry: Option<&Serving>,
) -> (TokenStream, TokenStream) {
    let spec = plan.source.spec;
    let inferred = spec.is_inferred();
    if !inferred && matches!(spec.driver, Driver::Present) {
        return Default::default();
    }
    let symbols = &spec.state_generics;
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let ns_fiber = &paths.fiber;
    let ns_h1 = &paths.h1;
    let api = &spec.name;
    let [g_id, g_date, g_wire, g_d, g_report, profile] =
        symbols.idents(["__ID", "__DATE", "__W", "__D", "__REPORT", "__PROFILE"]);
    let [v_config, v_state, v_brand, n_until, n_clock] =
        symbols.idents(["config", "state", "brand", "__deadline", "__clock"]);
    let [
        v_watch,
        v_driver,
        v_prep,
        v_wait,
        v_native,
        v_core,
        v_plan,
        v_sess,
    ] = symbols.idents([
        "__watch",
        "__driver",
        "__prepared",
        "__wait",
        "__native",
        "__core",
        "__plan",
        "__session",
    ]);
    let [v_error, v_app, v_result, v_value] =
        symbols.idents(["__error", "__app", "__result", "__state_value"]);
    let [domains, seed] = symbols.idents(["__domains", "__seed"]);
    let ns_drive = quote!(#ns_fiber::dope::core::driver);
    let ns_exec = quote!(#ns_fiber::dope::core::executor);
    let ns_prov = quote!(#ns_fiber::dope::core::client::provider);
    let ns_list = quote!(#ns_fiber::dope::manifold::network::listener);
    let [native, net] = symbols.idents(["__Native", "__Transport"]);
    let bound = quote!(
        #native: #ns_list::native::Listen<#net>,
        #net: #ns_fiber::dope::net::Listen<Prepared: #ns_fiber::dope::manifold::app::env::quota::Family>
    );
    let peer = quote!((): #ns_list::handler::For<#net::Prepared>);
    let family = quote!(#native, #net);
    let deadline = quote!(#ns_h1::server::deadline::policies::Input);
    let topology = quote!(#ns_h1::server::run::Plan<#g_id, #g_date, #profile,
        #ns_fiber::dope::manifold::app::receive::Delivery<#ns_fiber::dope::manifold::app::receive::Borrowed, false, true>, #deadline, #family>);
    let ns_lend = quote!(#ns_fiber::dope::core::topology::lending);
    let ns_build = quote!(#ns_fiber::server::Build);
    let build_e = quote!(#ns_fiber::dope::manifold::BuildError);
    let report_b = quote!(#ns_fiber::dope::core::dope_sys::io::reactor::event::Report<Event =
        <#ns_fiber::dope::core::ring::Engine as #ns_fiber::dope::core::ring::Spec>::Reported
    >);
    let select = matches!(plan.source.duplex.state(), duplex::State::Enabled)
        .then(|| quote!(.gated_scoped()));
    let (claim, token) = if plan.has_tasks(exec) {
        (quote!(#v_brand.token(),), quote!(#v_brand))
    } else {
        (TokenStream::new(), quote!(_))
    };
    let disabled = quote!(#ns_core::life::mode::Disabled);
    let (factory, state, clock, driver, reject, makers) = if inferred {
        let makers = (!exec.fibers().is_empty()).then(|| {
            let makers = app::produces(
                paths,
                spec,
                exec,
                &quote!(()),
                &quote!(()),
                &syn::parse_quote!('_),
                Some(&quote!(&#v_value)),
            );
            quote!(#makers,)
        });
        (
            quote!(#api::try_new),
            quote!(&#v_value),
            quote!(#n_clock),
            quote!(#v_driver),
            quote!(#v_sess.reject(#v_error)),
            makers,
        )
    } else {
        let values = (!matches!(spec.state, State::Declared { .. }))
            .then(|| spec.constructors().arguments());
        (
            quote!(Self::try_new::<#values #g_wire, #g_id, #native, #g_d, #disabled>),
            quote!(#v_state),
            quote!(#n_clock),
            quote!(&mut #v_driver),
            quote!(::core::result::Result::Err(#v_error)),
            None,
        )
    };
    let mode = (!inferred).then(|| quote!(#disabled(()),));
    let build = quote! {
        let #v_app = match #factory(
            #claim #state, #v_config, #mode #v_prep.binding(#v_driver.driver_ref()),
            #n_until, #clock, #makers
        ) {
            ::core::result::Result::Ok(#v_app) => #v_app,
            ::core::result::Result::Err(#v_error) => {
                let #v_error = #build_e::Factory(#v_error);
                return #reject;
            }
        };
        let (#v_watch, #v_wait) = #v_watch.split();
        let #v_native = match #v_prep.build(#v_app, #v_watch, #driver, #domains) {
            ::core::result::Result::Ok(#v_native) => #v_native,
            ::core::result::Result::Err(#v_error) => {
                let #v_error = #build_e::Create(#v_error);
                return #reject;
            }
        };
    };
    if !inferred {
        let server = symbols.ident("server");
        let [v_inst, v_hash, v_date, v_wire] =
            symbols.idents(["__install", "__hash", "__date", "__wire"]);
        let [l_wire, l_env, g_clock, l_core] = symbols.lives(["__w", "env", "clock", "__core"]);
        let [g_prep, g_start, g_error] = symbols.idents(["__PREPARE", "__STARTUP", "__E"]);
        let (state_ty, declared) = match &spec.state {
            State::Declared {
                state, generics, ..
            } => (state, generics),
            _ => (spec.state.ty(), spec.constructors()),
        };
        let lives = &declared.lifetimes;
        let decls = &declared.parameters;
        let clauses = &declared.predicates;
        let args = declared.application();
        let api = quote!(#api #args);
        let [cause, value, error, startup] = outcome(ns_fiber, &g_start, &g_error);
        return (
            quote! {
                impl<#(#lives,)* #(#decls,)* #bound> #ns_fiber::server::Serve<#state_ty, #family> for #api
                where #peer, #(#clauses,)*
                {
                    type Config = #config;
                    type Input = #input;
                    fn plan<#g_id: #ns_fiber::Identity, #g_date: #ns_fiber::Identity,
                        #profile: #ns_fiber::dope::core::driver::settings::Profile
                            + #ns_fiber::dope::manifold::timing::Policy>(
                        #server: #topology,
                    ) -> #ns_h1::server::run::Plan<#g_id, #g_date, #profile, Self::Input, #deadline, #family> {
                        #server #select
                    }
                    fn run<#l_env, #l_wire, #g_clock, #l_core: 'd,
                        'd: #l_wire + #l_env + #g_clock, #g_wire, #g_id, #g_date,
                        #profile, #g_prep, #g_d, #g_start, #g_report, #g_error>(
                        #v_state: &#l_env #state_ty, #v_config: Self::Config,
                        #v_plan: #ns_h1::server::run::Plan<#g_id, #g_date, #profile, Self::Input, #g_d, #family>,
                        #v_wire: #g_prep, #n_clock: &#g_clock #ns_http::field::date::Clock,
                        #v_core: &mut #ns_drive::life::Core<#l_core, 'd, #g_start, #g_report>,
                        (#domains, #seed): (
                            &'d mut <Self::Input as #ns_fiber::dope::manifold::app::receive::Resources>::Domains,
                            #ns_fiber::o3::base::cell::region::Seed<'d, #g_id::Path>,
                        ),
                    ) -> ::core::result::Result<
                        (::core::result::Result<#value, #error>, ::core::option::Option<#ns_exec::session::Shutdown>),
                        #ns_lend::Error<#cause, ::core::convert::Infallible, #startup>,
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
                        let #v_result = #ns_fiber::o3::base::cell::region::Seed::scope(&mut (), |#token, ()| {
                            let mut #v_driver = #v_core.driver();
                            let #v_prep = #v_inst.prepare(#v_hash, &mut #v_driver, #seed)
                                .map_err(#build_e::Create)?;
                            #build
                            let #v_date = #ns_fiber::dope::manifold::timing::interval::Interval::<#g_date>
                                ::every_second(&mut #v_driver).map_err(#build_e::Create)?;
                            let #v_native = #ns_h1::server::run::Root::new(#v_native, #n_clock, #v_date);
                            ::core::result::Result::Ok(
                                #ns_exec::session::OBSERVE.run(#v_core, #v_native, (), |#v_app| #v_app.drive_until((), #v_wait)),
                            )
                        }).map_err(|#v_error| #ns_lend::Error::Build(#ns_build::Listener(#v_error)))?;
                        #v_watch.finish(#v_result).map_err(#ns_lend::Error::Run)
                    }
                }
            },
            TokenStream::new(),
        );
    }
    let [v_prov, v_head, v_store, v_port, v_pend, v_output] = symbols.idents([
        "__provider",
        "__head",
        "__storage",
        "__port",
        "__pending",
        "__output",
    ]);
    let [listen, client, source] = symbols.idents(["__listen", "__client", "__source"]);
    let entry = entry.map(
        |Serving {
             plan,
             provider,
             config,
             clock,
             core,
             client: pay,
             listener,
             entries: _entries,
         }| {
            quote! {
                let #v_plan = (#plan) #select;
                let #v_prov = #provider;
                let #v_config = #config;
                let #n_clock = #clock;
                let #v_core = #core;
                let (#source, #client) = #pay;
                let (#domains, #listen) = #listener;
            }
        },
    );
    let body = quote!({
        #entry
        let mut #v_store = ::core::default::Default::default();
        let (#v_port, #v_pend) = #ns_prov::Setup::prepare(
            #v_prov, &mut #v_store, &mut #v_core.driver(), #client,
        ).map_err(|#v_error| #ns_lend::Error::Build(
            #ns_build::Wire(#ns_prov::Build::Prepare(#v_error)),
        ))?;
        let #v_native = #ns_prov::Bind::bind(
            &#v_port, (#v_pend, #source), &mut #v_core.driver(),
        ).map_err(|#v_error| #ns_lend::Error::Build(
            #ns_build::Wire(#ns_prov::Build::Native(#v_error)),
        ))?;
        let mut #v_watch = #ns_list::Watch::new();
        let (#v_result, ()) = #ns_exec::session::OBSERVE.lend(#v_core, #v_native, |#v_core, #v_head| {
            let #v_value = #v_head.root_client();
            let #v_output = #ns_fiber::o3::base::cell::region::Seed::scope(&mut (), |#token, ()| {
                let (#v_prep, #n_until) = match #v_plan.prepare_in(
                    #ns_fiber::dope::manifold::network::wire::Identity, #n_clock, &mut #v_core.driver(), #listen,
                ) {
                    ::core::result::Result::Ok(#v_prep) => #v_prep,
                    ::core::result::Result::Err(#v_error) => {
                        return #ns_exec::session::Completed::reject(#v_core, #v_head, #build_e::Create(#v_error));
                    }
                };
                let mut #v_sess = match #ns_exec::session::Install::admit(#v_core, #v_head, ()) {
                    ::core::result::Result::Ok(#v_sess) => #v_sess,
                    ::core::result::Result::Err(#v_error) => return #v_error,
                };
                let #v_driver = #v_sess.driver();
                #build
                #v_sess.drive_until(#v_native, (), #v_wait)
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
    });
    let State::Setup {
        source: provider,
        generics,
        ..
    } = &spec.state
    else {
        return (TokenStream::new(), body);
    };
    let vis = spec.vis.member();
    let lives = &generics.lifetimes;
    let params = &generics.parameters;
    let preds = &generics.predicates;
    let (start, env) = (symbols.ident("__STARTUP"), symbols.lifetime("__env"));
    let setup = quote!(#ns_prov::Build<
        <#provider as #ns_prov::Setup>::Error, <#provider as #ns_prov::Setup>::NativeError,
    >);
    let [cause, value, error, startup] = outcome(ns_fiber, &start, setup);
    let resource = quote!(#ns_fiber::dope::manifold::app::receive::Resources);
    let grant = quote!(#ns_fiber::o3::base::cell::region::Seed);
    let method = quote! {
        impl #api {
            #vis fn serve<
                #(#lives,)* #env: 'd, 'd, #(#params,)* #g_id, #g_date, #profile, #bound, #start, #g_report,
            >(
                #v_plan: #ns_h1::server::run::Plan<#g_id, #g_date, #profile, #input, #deadline, #family>,
                #v_prov: #provider,
                #v_config: #config,
                #n_clock: &#ns_http::field::date::Clock,
                #v_core: &mut #ns_drive::life::Core<#env, 'd, #start, #g_report>,
                (#source, #client): (
                    &'d mut <#provider as #ns_drive::settings::Resource>::Domains,
                    #grant<'d, <<#provider as #ns_prov::Setup>::Key as #ns_fiber::Identity>::Path>,
                ),
                (#domains, #listen): (
                    &'d mut <#input as #resource>::Domains, #grant<'d, #g_id::Path>,
                ),
            ) -> ::core::result::Result<
                (::core::result::Result<#value, #error>, ::core::option::Option<#ns_exec::session::Shutdown>),
                #ns_lend::Error<#cause, ::core::convert::Infallible, #startup>,
            >
            where #peer, #(#preds,)*
                #provider: #ns_prov::Setup + 'd,
                #g_id: #ns_fiber::Identity + 'd,
                #g_date: #ns_fiber::Identity,
                #profile: #ns_drive::settings::Profile + #ns_fiber::dope::manifold::timing::Policy,
                #start: #ns_exec::Startup,
                #g_report: #report_b,
            { #body }
        }
    };
    (method, TokenStream::new())
}

fn outcome(
    fiber: &impl ToTokens,
    startup: impl ToTokens,
    cause: impl ToTokens,
) -> [TokenStream; 4] {
    let exec = quote!(#fiber::dope::core::executor);
    [
        quote!(#fiber::server::Build<#cause>),
        quote!(#exec::Requested<#startup>),
        quote!(#fiber::dope::manifold::network::listener::ExecutionError),
        quote!(<#startup as #exec::Startup>::Error),
    ]
}
