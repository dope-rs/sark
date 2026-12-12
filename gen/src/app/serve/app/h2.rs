use crate::{app::serve::handle::Context, macros::tokens::local, runtime::paths::Path};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn constructors(
    context: &Context<'_, '_, '_>,
    (h2, calls): (&Path, &TokenStream),
    method_d: &Option<TokenStream>,
    brand: &Option<TokenStream>,
    schema: &TokenStream,
    (binds, ids_prep): (Option<TokenStream>, &TokenStream),
    core: TokenStream,
) -> TokenStream {
    let paths = context.paths;
    let source = context.plan;
    let name = &context.name;
    let spec = source.spec;
    let symbols = &spec.state_generics;
    let [g_id, g_wire, g_mode] = symbols.idents(["__ID", "__W", "__M"]);
    let [n_bind, v_brand, v_state, v_config] =
        symbols.idents(["__binding", "brand", "state", "config"]);
    let [g_brand, l_env] = symbols.lives(["brand", "env"]);
    let [f_core, f_life, f_stamp] = ["core", "lifecycle", "stamp"].map(local);
    let fail = quote!(#h2::server::runtime::startup::Failure);
    let never = quote!(::core::convert::Infallible);
    let ns_core = &paths.core;
    let ns_fiber = &paths.fiber;
    let http = &paths.http;
    let vis = spec.vis.member();
    let state_ty = spec.state.ty();
    let ctor = spec.constructors();
    let lives = &ctor.lifetimes;
    let clauses = &ctor.predicates;
    let routes = &source.schema.routes;
    let [g_fault, g_rpc] = symbols.idents(["__FAULT", "__RPC"]);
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
    ] = symbols.idents([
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
    let brand_v = brand.is_some().then(|| quote!(#v_brand,));
    let (quota, registry, reg_ty) = if binds.is_some() {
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
            #h2::conn::config::Validated<#http::field::metadata::block::Plan>,
        >);
    let common = quote! {
        'd: #l_env, #( #lives: #l_env, )*
        #g_id: #ns_fiber::Identity + 'd,
        #g_wire: #ns_fiber::dope::manifold::network::wire::Spec + 'd,
        #( #clauses, )* #routes #calls
    };
    let entries = [false, true]
        .into_iter()
        .filter(|mixed| !*mixed || matches!(paths.grpc, Path::Found(_)))
        .map(|mixed| {
            let (method, bank_l, params, svc_arg, service, bytes, failure, leaf, rpc_b) = if mixed {
                let grpc = &paths.grpc;
                let bank = quote!(&#l_bank #grpc::server::Bank<#g_rpc>);
                let selected = quote!(<#bank as #h2::server::app::Spec<'d, #g_id>>);
                (
                    quote!(try_h2_grpc),
                    quote!(#l_bank: #l_env,),
                    quote!(#g_rpc: #l_env,),
                    quote!(#v_svc: #bank,),
                    quote!(#v_svc),
                    quote!(#selected::layout(&#v_svc, &()).bytes()),
                    quote!(#selected::Failure),
                    quote!(#selected::Build),
                    quote! {
                        #g_rpc: #grpc::server::call::raw::Application<'d>,
                        for<'__item> &'__item <#g_rpc::Producer as ::core::iter::Iterator>::Item:
                            #grpc::encode::raw::Payload,
                    },
                )
            } else {
                (
                    quote!(try_h2),
                    quote!(),
                    quote!(),
                    quote!(),
                    quote!(()),
                    quote!(0),
                    never.clone(),
                    never.clone(),
                    quote!(),
                )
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
                            'd, #g_id, Config = #h2::server::Config, Due = #h2::server::task::timers::Due,
                            Failure = #failure, Build = #h2::server::task::Build<#leaf>,
                        > + #l_env,
                        #g_wire, #g_fault, #g_mode, #ns_core::deadline::control::Disabled,
                    >,
                    #fail<#prepare>,
                >
                where
                    #common #rpc_b
                    #g_mode: #h2::server::task::Transport<'d, #g_id> + #l_env,
                    #g_fault: #ns_core::life::session::report::Report<
                        #ns_fiber::dope::manifold::network::listener::conn::Id<'d, #g_id>,
                        #h2::stream::Key,
                        #h2::conn::Error,
                        Sink: #h2::server::app::link::Wire<
                            'd, #g_wire, #g_id,
                            #h2::server::runtime::Build<#h2::server::task::Build<#leaf>>,
                        >,
                    > + #l_env,
                {
                    let (#v_plan, #v_cap, #v_mode, #v_fault) = #v_plan.into_parts();
                    let (#v_core, #v_proto, #v_reg) = Self::#helper::<#g_id, #g_wire>(
                        #brand_v #v_state, #v_config, #v_plan, #v_cap, #n_bind, #bytes,
                    )?;
                    let app = #name {
                        #f_core: #v_core,
                        #f_life: #ns_core::life::mode::Disabled(()),
                        #f_stamp: (#v_reg, #service),
                    };
                    Ok(#h2::server::runtime::app::App::new(
                        app, #v_proto, #v_mode, #ns_core::deadline::control::Disabled, #v_fault,
                    ))
                }
            }
        });
    quote! {
        #(#entries)*

        #[inline(always)]
        fn #helper<
            #g_brand: #l_env, #l_env, #method_d
            #g_id, #g_wire,
        >(
            #brand
            #v_state: &#l_env #state_ty,
            #v_config: #ns_fiber::Config,
            #v_plan: #h2::server::Plan,
            #v_cap: usize,
            #n_bind: #ns_fiber::dope::core::driver::Binding<'d>,
            #v_bytes: usize,
        ) -> ::core::result::Result<
            (
                impl #h2::server::task::raw::Worker<
                    'd, #g_id, Registry = #reg_ty,
                > + #l_env,
                #plan,
                #reg_ty,
            ),
            #fail<#prepare>,
        >
        where
            #common
        {
            #schema
            let #v_proto = #v_plan.admit(#v_bytes).map_err(#fail::Protocol)?;
            #binds
            #ids_prep
            let #quota = #ns_fiber::o3::depot::capacity::Count::try_from(#v_cap)
                .map_err(#fail::TaskCapacity)?
                .nonzero().ok_or(#fail::ZeroTaskCapacity)?;
            let #v_reg = #registry;
            let #v_proto = #v_proto.try_connect::<#connect>().map_err(#fail::Protocol)?;
            Ok((#core, #v_proto, #v_reg))
        }
    }
}
