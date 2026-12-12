use crate::{
    app::{
        serve::{
            self,
            bounds::Schema,
            duplex,
            handle::{decode, dispatch, head::plan},
        },
        spec,
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(in crate::app) fn build(
    paths: &Paths,
    spec: &spec::Spec,
) -> syn::Result<proc_macro2::TokenStream> {
    let f_state = local("state");
    let symbols = &spec.state_generics;
    let v_state = symbols.ident("state");
    let l_state = symbols.lifetime("__state");
    use quote::quote;

    let name = &spec.name;
    let env = symbols.lifetime("env");
    let entries = spec
        .route_specs
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            let schema = entry.schema(paths, spec.state.ty(), &env);
            serve::RouteSpec::new(index, entry, spec::Kind::Sync, (), schema)
        })
        .collect::<Vec<_>>();
    let entries = &entries;
    let methods = dispatch::Methods::build(paths, spec);
    let connect = entries
        .iter()
        .fold(duplex::Connect::Disabled, |connect, item| {
            connect.register(item.entry)
        });
    let head = plan::build(paths, spec, &methods, entries, connect);
    let decode = decode::Decode::build(paths, spec, &head, entries);
    let vis = spec.vis.member();
    let item_vis = spec.vis.item([name]);
    let state_ty = spec.state.ty();
    let schema = Schema::new(paths, spec, entries);
    let checks = &schema.checks;
    let lives = &spec.state_generics.lifetimes;
    let decls = &spec.state_generics.parameters;
    let values = spec.state_generics.arguments();
    let clauses = &spec.state_generics.predicates;
    let routes = &schema.routes;
    let bounds = quote! {
        #( #clauses, )*
        #routes
    };
    let (args, router) = match &spec.state {
        spec::State::Empty(_) => (
            quote!(),
            quote! {
                #[derive(::core::clone::Clone, ::core::marker::Copy)]
                #item_vis struct #name(());

                impl #name {
                    #vis const fn new() -> Self {
                        #checks
                        Self(())
                    }
                }

                const _: () = ::core::assert!(::core::mem::size_of::<#name>() == 0);
            },
        ),
        spec::State::Bound(_)
        | spec::State::Declared { .. }
        | spec::State::Setup { .. }
        | spec::State::Value(_) => {
            let decl = quote!(<#l_state, #( #lives: #l_state, )* #( #decls, )*>);
            let args = quote!(<#l_state, #( #lives, )* #values>);
            let router = quote! {
                #[repr(transparent)]
                #item_vis struct #name #decl
                where
                    #( #clauses, )*
                {
                    #f_state: &#l_state #state_ty,
                }

                impl #decl #name #args
                where
                    #bounds
                {
                    #[inline(always)]
                    #vis const fn new(#v_state: &#l_state #state_ty) -> Self {
                        #checks
                        Self { #f_state: #v_state }
                    }
                }
            };
            (args, router)
        }
    };
    let decode_d = match &spec.state {
        spec::State::Empty(_) => quote!(<'d>),
        spec::State::Bound(_)
        | spec::State::Declared { .. }
        | spec::State::Setup { .. }
        | spec::State::Value(_) => quote!(<'d, #l_state, #( #lives: #l_state, )* #( #decls, )*>),
    };
    let Schema {
        requests, heads, ..
    } = &schema;
    let decoder = decode.implement(paths, &decode_d, quote!(#name #args where #requests #heads));

    Ok(quote! {
        #decoder
        #router
    })
}
