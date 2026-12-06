mod run;

use std::iter;

use crate::{
    app::{
        inputs::Serving,
        serve::{self, duplex, flat, handle},
        spec::{Driver, State},
    },
    macros::tokens::local,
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
    context: &handle::Context<'_, 'source, 'spec>,
    plan: &handle::H1Plan<'source, 'spec>,
    prep: &proc_macro2::TokenStream,
    task_f: &proc_macro2::TokenStream,
    entry: Option<&Serving>,
) -> Extras {
    use quote::quote;
    let paths = context.paths;
    let source = context.plan;
    let exec = context.exec;
    let core = &context.core_ident;
    let inner = &context.name;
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
    let [g_d, g_mode, g_id, g_store, g_wire] =
        symbols.idents(["__D", "__MODE", "__ID", "__P", "__W"]);
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let ns_fiber = &paths.fiber;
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
    let clauses = &ctor.predicates;
    let declared = matches!(spec.state, State::Declared { .. });
    let fn_lives = (!declared).then(|| quote!(#(#lives,)*));
    let fn_types = (!declared).then(|| quote!(#(#decls,)*));
    let fn_drv = (!(declared && matches!(spec.driver, Driver::Present))).then(|| quote!('d,));
    let routes = &spec.route_bounds;
    let item_b = exec.stream_reqs(paths, spec);
    let (futures, makers) = exec.producers();
    let makers = makers.collect::<Vec<_>>();
    let (out_ty, bound_ty): (Vec<_>, Vec<_>) = exec
        .outputs()
        .map(|inline| (&inline.output, &inline.bound))
        .unzip();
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
    let startup = branded.then(|| {
        let counts = flat::counts(paths, source, exec);
        quote! {
            let #v_tasks = #ns_fiber::o3::depot::capacity::Count::new(
                #v_config.capacity().min(u32::MAX as usize) as u32,
            );
            #counts
            let #v_tasks = #ns_fiber::dope::core::executor::task::storage::fixed::Slab::try_with(#v_tasks)
                .map_err(#ns_h1::server::listener::bind::Error::Allocation)?;
            let #v_tasks = #ns_fiber::dope::core::executor::task::storage::Scope::new(#v_tasks, #v_brand);
        }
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
    let mode_param = (!infer).then(|| quote!(#g_mode,));
    let mode_input = (!infer).then(|| quote!(#v_mode:#g_mode,));
    let (mode_ty, mode) = if infer {
        let disabled = quote!(#ns_core::life::mode::Disabled);
        (disabled.clone(), disabled)
    } else {
        (quote!(#g_mode), quote!(#v_mode))
    };
    let tag = quote!(
        <#mode_ty as #ns_core::life::sequence::Mode<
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
                #(#captures,)*#g_wire,#g_id,#g_d,#mode_param #prod_p>,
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
    let mode_b = (!infer).then(|| {
        quote! {
            #g_mode: #ns_core::life::sequence::Mode<
                #ns_fiber::dope::manifold::network::listener::conn::Id<'d,#g_id>,
                TransportTag: 'd,
            > + #l_env,
        }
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
        #mode_b
    };
    let time_i = (!exec.fibers().is_empty()).then(|| quote!(#f_time: #n_bind.timer(),));
    let out_mark = if infer {
        quote!(fn() -> (#(#out_ty,)* #(#bound_ty,)*),)
    } else {
        let inferred = iter::repeat_n(quote!(_, _), out_ty.len());
        quote!(fn() -> (#(#inferred,)*),)
    };
    let create = quote! {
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
            #g_id:#ns_fiber::Identity+#l_env,#g_d,#mode_param #prod_p
        >(
            #brand
            #v_state:&#l_env #state_ty,#v_config:#config,#mode_input
            #n_bind:#ns_fiber::dope::core::driver::Binding<'d>,
            #n_until:#g_d,#n_clock:&#g_clock #ns_h1::server::date::Clock,
            #prod_arg
        )->#ctor_out
        where #bounds
        { #create }
    };
    let (defs, entry) = run::build(paths, plan, exec, &config, &input, entry);
    Extras {
        definitions: defs,
        core_fields: fields,
        public_methods: methods,
        core_initializers: init,
        entry,
    }
}
