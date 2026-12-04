use crate::{
    app::serve,
    runtime::paths::{Path, Paths},
};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn constructors(
    paths: &Paths,
    source: &serve::ProtocolPlan<'_>,
    exec: &serve::Execution<'_, '_>,
    h2: &Path,
    active: bool,
    queued_b: bool,
    name: &syn::Ident,
    core_id: &syn::Ident,
    g_id: &syn::Ident,
    g_wire: &syn::Ident,
    g_mode: &syn::Ident,
    n_bind: &syn::Ident,
    v_brand: &syn::Ident,
    v_state: &syn::Ident,
    v_config: &syn::Ident,
    f_core: &syn::Ident,
    f_life: &syn::Ident,
    f_stamp: &syn::Ident,
    f_state: &syn::Ident,
    f_mark: &syn::Ident,
    g_brand: &syn::Lifetime,
    l_env: &syn::Lifetime,
    method_d: &Option<TokenStream>,
    brand: &Option<TokenStream>,
    time_i: &Option<TokenStream>,
    schema: &TokenStream,
    core_i: &TokenStream,
    ids_prep: &TokenStream,
    out_mark: &TokenStream,
    fail: TokenStream,
    never: TokenStream,
    target: TokenStream,
    binds: TokenStream,
    fields: TokenStream,
) -> TokenStream {
    let spec = source.spec;
    let symbols = &spec.state_generics;
    let ns_core = &paths.core;
    let ns_fiber = &paths.fiber;
    let vis = &spec.vis;
    let state_ty = spec.state.ty();
    let ctor = spec.constructors();
    let lives = &ctor.lifetimes;
    let clauses = &ctor.predicates;
    let routes = &spec.route_bounds;
    let [g_fault, g_rpc, g_call, g_items, g_meta] =
        symbols.idents(["__FAULT", "__RPC", "__CALL", "__ITEMS", "__META"]);
    let l_bank = symbols.lifetime("__bank");
    let [
        v_plan,
        v_cap,
        v_mode,
        v_fault,
        v_proto,
        v_quota,
        v_reg,
        v_svc,
        v_core,
        v_bytes,
        helper,
    ] = symbols.locals([
        "plan",
        "task_cap",
        "mode",
        "fault",
        "__protocol",
        "__quota",
        "__registry",
        "service",
        "__core",
        "__bytes",
        "__core_h2",
    ]);
    let prepare = quote!(#ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::PrepareError);
    let connect = matches!(
        source.duplex.connect(),
        crate::app::serve::duplex::Connect::Enabled
    );
    let (task_b, _) = exec.task_bounds(paths, spec, &never, &never);
    let invoke_b = spec.invocations(
        paths,
        spec.route_specs
            .iter()
            .filter(|entry| !entry.mode.is_upgrade()),
        &never,
        &never,
        false,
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
                let selected = quote!(<#bank as #h2::server::app::raw::Spec<'d, #g_id>>);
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
                        impl #h2::server::app::raw::Spec<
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
}
