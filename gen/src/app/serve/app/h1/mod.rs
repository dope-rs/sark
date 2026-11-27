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
        v_obs,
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
        "observer",
        "retention",
        "state",
        "tasks",
    ]);
    let [l_wire, l_env, g_brand, g_clock] = symbols.lives(["__w", "env", "brand", "clock"]);
    let [g_date, g_d, g_o, g_id, g_store, g_wire] =
        symbols.idents(["__DATE", "__D", "__O", "__ID", "__P", "__W"]);
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let ns_fiber = &paths.fiber;
    let ns_h1 = &paths.h1;
    let spec = source.spec;
    let vis = &spec.vis;
    let schema = spec.route_plan.check_schema(paths, spec);
    let state_ty = spec.state.ty();
    let lives = &symbols.lifetimes;
    let decls = &symbols.parameters;
    let values = &symbols.arguments;
    let clauses = &symbols.predicates;
    let routes = &spec.route_bounds;
    let (items, item_bounds) = exec.stream_bounds(paths, spec);
    let branded = !exec.tasks().is_empty();
    let brand = branded.then(|| {
        quote!(
            #v_brand: #ns_fiber::dope_fiber::task::storage::scope::Brand<#g_brand>,
        )
    });
    let counts = serve::flat::counts(paths, spec, exec, false);
    let startup = branded.then(|| quote! {
        let #v_tasks = #ns_fiber::o3::depot::capacity::Count::new(
            #v_config.capacity().min(u32::MAX as usize) as u32,
        );
        #counts
        let #v_tasks = #ns_fiber::dope_fiber::task::storage::fixed::Slab::try_new_with_capacity(#v_tasks)
            .map_err(#ns_h1::server::listener::bind::Error::Allocation)?;
        let #v_tasks = #ns_fiber::dope_fiber::task::storage::scope::Owned::new(#v_tasks, #v_brand);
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
    let mut sync = source
        .entries
        .iter()
        .filter(|route| matches!(route.mode, serve::Mode::Sync))
        .map(|route| &route.entry.route)
        .peekable();
    let (fields, init, owned, gzip) = if sync.peek().is_some() {
        let coding = quote! {
            <#ns_h1::wire::output::Select<{
                false #( || ::core::matches!(
                    <#sync as #ns_h1::route::PolicyOf>::POLICY.mode,
                    #ns_h1::route::Mode::Gzip | #ns_h1::route::Mode::RequiredGzip,
                ) )*
            }> as #ns_h1::wire::output::Selected>::Compression
        };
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
    let returned = |tag: proc_macro2::TokenStream, observed: bool| {
        let http1 = plan.cleartext.map(|ns_h2| {
            quote! {
                + #ns_h2::server::runtime::cleartext::Http1<
                    #l_wire, 'd, #g_id, TransportTag = #tag,
                >
            }
        });
        let observer = observed.then(|| quote!(#g_o,));
        quote! {
            ::core::result::Result<
                impl #ns_fiber::dope::manifold::network::listener::handler::Application<
                    #l_wire, 'd, #g_id, Wire = #g_wire, Input = #input,
                    Egress = #output,
                    EgressTag = #tag,
                    EgressMode = #ns_fiber::dope::manifold::network::connection::egress::exec::Guaranteed<#egress_bound>,
                >
                + #ns_core::duplex::Application<'d>
                #http1
                + use<#l_wire,#g_brand,#l_env,#g_clock,#(#lives,)*'d,
                    #(#captures,)*#g_wire,#g_id,#g_d,#observer #(#items,)*>,
                #ns_h1::server::listener::bind::Error,
            >
        }
    };
    let ctor_out = returned(quote!(()), false);
    let observed_out = returned(quote!(#ns_core::life::sequence::observed::Tag), true);
    let storage_bounds = &plan.state.bounds;
    let bounds = quote! {
        #storage_bounds
        #(#clauses,)*
        #(#routes)*
        #(#item_bounds)*
        #state_ty: #ns_h1::server::listener::failure::Policy<#g_wire>,
        #g_d: #ns_h1::server::deadline::policies::Policy<'d,#g_id>,
    };
    let time_init = (!exec.fibers().is_empty()).then(|| quote!(#f_time: #n_bind.timer(),));
    let construct = |mode: proc_macro2::TokenStream| {
        quote! {
            #schema
            #unpack
            #startup
            #prep
            let #v_life = #ns_h1::server::deadline::policies::Policy::bind(
                #n_until, #mode, #n_bind.owners(),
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
                    )>,
                },
                #f_life: #v_life,
                #f_stamp: #stamp,
            })
        }
    };
    let create = construct(quote!(#ns_core::life::mode::Disabled));
    let observed = construct(quote!(#ns_core::life::mode::Observed::new(#v_obs)));
    let methods = quote! {
        #vis fn try_new<
            #l_wire,#g_brand:#l_env,#l_env,#g_clock,#(#lives:#l_env,)*
            'd:#l_wire+#l_env+#g_clock,#(#decls,)*
            #g_wire:#ns_fiber::dope::manifold::network::connection::pool::recv::input::Execution+'d,
            #g_id:#ns_fiber::Identity+#l_env,#g_d,#(#items,)*
        >(
            #brand
            #v_state:&#l_env #state_ty,#v_config:#config,
            #n_bind:#ns_fiber::dope::core::driver::Binding<'d>,
            #n_until:#g_d,#n_clock:&#g_clock #ns_h1::server::date::Clock,
        )->#ctor_out
        where #bounds
        { #create }

        #vis fn try_with_observer<
            #l_wire,#g_brand:#l_env,#l_env,#g_clock,#(#lives:#l_env,)*
            'd:#l_wire+#l_env+#g_clock,#(#decls,)*
            #g_wire:#ns_fiber::dope::manifold::network::connection::pool::recv::input::Execution+'d,
            #g_id:#ns_fiber::Identity+#l_env,#g_d,
            #g_o:#ns_core::life::Observer<
                #ns_fiber::dope::manifold::network::listener::conn::Id<'d,#g_id>,u64,
            >+#l_env,
            #(#items,)*
        >(
            #brand
            #v_state:&#l_env #state_ty,#v_config:#config,#v_obs:#g_o,
            #n_bind:#ns_fiber::dope::core::driver::Binding<'d>,
            #n_until:#g_d,#n_clock:&#g_clock #ns_h1::server::date::Clock,
        )->#observed_out
        where #bounds
        { #observed }
    };
    let runs = matches!(spec.driver,Driver::Absent).then(|| {
        let api=&spec.name;
        let profile=symbols.ident("__PROFILE");
        let prepare=symbols.ident("__Prepare");
        let watch_life=symbols.lifetime("__watch");
        let [install,hash,watch,driver,prepared,app,listener,wait]=symbols.locals([
            "install","hash","watch","driver","prepared","app","listener","wait",
        ]);
        let server=symbols.local("server");
        let select=matches!(duplex,duplex::State::Enabled).then(||quote!(.gated_scoped()));
        let claim=branded.then(||quote!(#v_brand,));
        let token=if branded {quote!(#v_brand)} else {quote!(_)};
        let inferred=items.iter().map(|_|quote!(_));
        quote! {
            impl<#(#lives,)*#(#decls,)*> #ns_fiber::server::Serve<#state_ty> for #api
            where #(#clauses,)*
            {
                type Config=#config;
                type Input=#input;
                fn plan<#g_id:#ns_fiber::Identity,#g_date:#ns_fiber::Identity,
                    #profile:#ns_fiber::dope::core::driver::settings::Profile
                        +#ns_fiber::dope::manifold::timing::Policy>(
                    #server:#ns_h1::server::run::Plan<#g_id,#g_date,#profile>,
                )->#ns_h1::server::run::Plan<#g_id,#g_date,#profile,Self::Input> {
                    #server #select
                }
                fn try_listener<#g_brand:#l_env,#l_env,#l_wire,#g_clock,#watch_life,
                    'd:#l_wire+#l_env+#g_clock,#g_wire,#g_id,#g_d,#profile,#prepare>(
                    #token:#ns_fiber::dope_fiber::task::storage::scope::Brand<#g_brand>,
                    #v_state:&#l_env #state_ty,#v_config:Self::Config,
                    #install:#ns_fiber::dope::manifold::network::listener::Install<
                        #l_wire,#g_id,#ns_fiber::dope::manifold::app::env::Bundle<
                            #ns_fiber::dope::net::tcp::Tcp,#g_wire,#profile,
                        >,#prepare,
                    >,
                    #hash:#ns_fiber::dope::runtime::random::HashState<'d>,
                    #n_until:#g_d,#n_clock:&#g_clock #ns_h1::server::date::Clock,
                    #watch:&#watch_life mut #ns_fiber::dope::manifold::network::listener::Watch<'d>,
                    #driver:&mut #ns_fiber::dope::core::driver::Local<'d>,
                )->::core::result::Result<
                    (
                        impl #ns_fiber::dope::core::executor::raw::App<'d>
                            +use<#g_brand,#l_env,#l_wire,#g_clock,#watch_life,#(#lives,)*'d,
                                #(#captures,)*#g_wire,#g_id,#g_d,#profile,#prepare>,
                        #ns_fiber::dope::manifold::network::listener::Wait<#watch_life,'d>,
                    ),
                    #ns_fiber::dope::manifold::BuildError<#ns_h1::server::listener::bind::Error>,
                >
                where
                    #g_wire:#ns_fiber::dope::manifold::network::connection::pool::recv::input::Execution+'d,
                    #g_id:#ns_fiber::Identity+'d,
                    #g_d:#ns_h1::server::deadline::policies::Policy<'d,#g_id>,
                    #profile:#ns_fiber::dope::core::driver::settings::Profile
                        +#ns_fiber::dope::manifold::timing::Policy,
                    #prepare:#ns_fiber::dope::manifold::network::connection::pool::change::Prepare<
                        #l_wire,'d,#g_id,#g_wire,
                    >,
                    #state_ty:#ns_h1::server::listener::failure::Policy<#g_wire>,
                {
                    let #prepared=#install.prepare(#hash,#driver)
                        .map_err(#ns_fiber::dope::manifold::BuildError::Create)?;
                    let #app=Self::try_new::<#(#values,)*#g_wire,#g_id,#g_d #(,#inferred)*>(
                        #claim #v_state,#v_config,#prepared.binding(#driver.driver_ref()),#n_until,#n_clock,
                    ).map_err(#ns_fiber::dope::manifold::BuildError::Factory)?;
                    let (#watch,#wait)=#watch.split();
                    let #listener=#prepared.build(#app,#watch,#driver)
                        .map_err(#ns_fiber::dope::manifold::BuildError::Create)?;
                    ::core::result::Result::Ok((#listener,#wait))
                }
            }
        }
    });
    Extras {
        definitions: quote!(#runs),
        core_fields: fields,
        public_methods: methods,
        core_initializers: init,
    }
}
