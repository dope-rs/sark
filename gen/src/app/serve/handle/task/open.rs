use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) fn generate(
    paths: &Paths,
    ctx: &handle::Context<'_, '_, '_>,
    prep: &syn::Ident,
) -> Vec<proc_macro2::TokenStream> {
    let [f_core, f_state] = ["core", "state"].map(local);
    let symbols = &ctx.plan.spec.state_generics;
    let [n_body, n_view, n_projected] = symbols.locals(["__body", "__view", "__projected"]);
    let [n_sess, v_cause] = symbols.locals(["__session", "cause"]);
    let [v_len, v_head] = symbols.locals(["content_length", "head"]);
    use quote::{format_ident, quote};

    let ns_core = &paths.core;
    let ns_http = &paths.http;

    let has_prepared = ctx.plan.entries.iter()
        .any(|item| matches!(item.kind, spec::Kind::Fiber | spec::Kind::Duplex));
    let environment = symbols.lifetime("env");
    let error = format_ident!("{}ProjectError", ctx.plan.spec.name);
    let state_ty = ctx.plan.spec.state.ty();
    let rejects = ctx
        .plan
        .entries
        .iter()
        .filter(|item| (!has_prepared
                || matches!(item.kind, spec::Kind::Fiber | spec::Kind::Duplex))
                && (item.kind != spec::Kind::Duplex || item.entry.upgrade))
        .map(|item| {
            let variant = &item.prepared;
            quote! {
                #prep::#variant(..) =>
                    ::core::result::Result::Err(
                        #ns_core::duplex::OpenError::Unsupported,
                    )
            }
        });
    rejects
        .chain(
            ctx.plan
                .entries
                .iter()
                .filter_map(|item| match item.mode {
                    serve::Mode::Duplex { family } if !item.entry.upgrade => Some((item, family)),
                    _ => None,
                })
                .map(|(item, family)| {
                    let entry = item.entry;
                    let variant = &item.prepared;
                    let slot = &item.request;
                    let route = &entry.route;
                    let request = entry.schema(paths, state_ty, &environment);
                    let wrapped = ctx.plan.duplex.wrap(family, true, quote!(#n_sess));
                    quote! {
                        #prep::#variant(#slot {
                            head: #v_head,
                            content_length: #v_len,
                        }) => {
                            match #v_len {
                                ::core::option::Option::Some(0)
                                | ::core::option::Option::None => {}
                                ::core::option::Option::Some(1..) => {
                                    return ::core::result::Result::Err(
                                        #ns_core::duplex::OpenError::Length,
                                    );
                                }
                            }
                            let #n_body =
                                <<#request as #ns_core::route::Schema>::Body
                                    as #ns_core::body::Policy>::empty_at::<'_, 'd>(&[]);
                            let #n_projected =
                                <<#request as #ns_core::route::Schema>::Head
                                    as #ns_core::request::raw::Projection<#request>>::borrow::<
                                        #ns_http::field::metadata::section::storage::Bytes
                                    >(&#v_head);
                            let #n_view = <#request as #ns_core::route::Project>::try_view(&#n_projected, #n_body)
                            .map_err(|#v_cause| {
                                #ns_core::duplex::OpenError::InvalidRequest(
                                    #error::#variant(#v_cause),
                                )
                            })?;
                            let #n_sess = <#route as #ns_core::duplex::Route<'_, #state_ty>>
                                ::open(#n_view, self.#f_core.#f_state);
                            ::core::result::Result::Ok(#wrapped)
                        }
                    }
                }),
        )
        .collect()
}
