use crate::{
    app::{route::Method, spec::Spec},
    runtime::paths::Paths,
    types::Generics,
};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn build(
    paths: &Paths,
    spec: &Spec,
    state: &syn::Type,
    generics: &Generics,
    h1: bool,
    active: bool,
    dual: &syn::Path,
) -> TokenStream {
    let api = &spec.name;
    let fiber = &paths.fiber;
    let core = &paths.core;
    let h3 = &paths.h3;
    let writes = spec
        .route_specs
        .iter()
        .all(|entry| entry.method == Method::Head)
        .then(|| {
            let server = quote!(#h3::manifold::server);
            quote!(const WRITES: #server::Writes = #server::Writes::Headers;)
        });
    let region = quote!(#fiber::o3::base::cell::region);
    let wire = quote!(#fiber::dope::manifold::network::wire);
    let launch = quote!(#dual::launch);
    let bind = quote!(#launch::Bind);
    let error = quote!(#h3::manifold::server::startup::BindError);
    let decl = generics.declaration();
    let args = generics.application();
    let bounds = &generics.predicates;
    let [a, g, t, u] = generics.lives(["__app", "__group", "__tcp", "__udp"]);
    let [s, d, p, tcp, udp, plan, input, router, tls] = generics.idents([
        "__state", "__driver", "__ports", "__tcp", "__udp", "__plan", "__input", "__router",
        "__wire",
    ]);
    let tc = active.then(|| quote!(#tcp,));
    let uc = active.then(|| quote!(#udp,));
    let (proto, setup) = if h1 {
        (
            quote!(#launch::Http),
            quote! {
                let (#plan, #input) = #p.plan.tcp.prepare_in(
                    #p.wire, &#p.owner.0, #d, #p.keys.tcp,
                ).map_err(#bind::Tcp)?;
                let #router = Self::try_new::<#wire::Identity, #fiber::KeyTag<0>, _, _, _>(
                    #tc #s, #p.tasks, #core::life::mode::Disabled(()),
                    #plan.binding(#d.driver_ref()), #input, &#p.owner.0,
                ).map_err(#bind::Http)?;
            },
        )
    } else {
        (
            quote!(#launch::H2),
            quote! {
                let ::core::result::Result::Ok(#tls) = #p.owner.0.bind(#p.wire);
                let (#input, #plan) = #p.plan.tcp.tasks(#p.tasks.capacity())
                    .report(#core::life::session::report::On(#launch::Report(#p.log)))
                    .prepare_in(#tls, #launch::Ports::hash(#d), #d, #p.keys.tcp)
                    .map_err(#bind::Tcp)?;
                let #router = Self::try_h2(
                    #tc #s, #p.tasks, #input, #plan.binding(#d.driver_ref()),
                ).map_err(#bind::H2)?.with_timer(#launch::DEADLINE);
            },
        )
    };
    quote! {
        impl #decl #launch::Listen<#state> for #api #args
        where #state: ::core::default::Default, #(#bounds,)*
        {
            type Tcp = #proto;
            #writes
            fn attach<#a, 'd: #a, #g: 'd, #t: #a, #u: #a>(
                #s: &#a #state,
                #d: &mut #fiber::driver::Local<'d>,
                #p: #launch::Ports<#a, 'd, #g, Self::Tcp>,
                #tcp: #region::Token<#region::Identity<#t>>,
                #udp: #region::Token<#region::Identity<#u>>,
            ) -> ::core::result::Result<
                impl #fiber::dope::core::executor::raw::App<'d> + #a, #bind,
            > {
                #setup
                let #tcp = #plan.build(#router, #p.watch.tcp, #d, &mut #p.domains.0)
                    .map_err(#bind::Tcp)?;
                let #router = Self::try_h3::<2>(
                    #uc #s, #p.tasks, #p.plan.udp.endpoint.binding(#d.driver_ref()),
                ).map_err(#error::Application).map_err(#bind::H3)?;
                let #udp = #p.watch.udp.bind(
                    #p.plan.udp, #d, (#p.keys.udp, &mut #p.domains.1),
                    #router, #p.log.0, #launch::DEADLINE,
                ).map_err(#error::Endpoint).map_err(#bind::H3)?;
                ::core::result::Result::Ok(#dual::Pair { tcp: #tcp, udp: #udp })
            }
        }
    }
}
