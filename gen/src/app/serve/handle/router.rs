use crate::{
    app::{
        serve::{
            self, duplex,
            handle::{decode, dispatch, head},
        },
        spec,
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(in crate::app) fn build(paths: &Paths, spec: &spec::Spec) -> proc_macro2::TokenStream {
    let f_state = local("state");
    let symbols = &spec.state_generics;
    let v_state = symbols.local("state");
    let l_state = symbols.lifetime("__state");
    use quote::quote;

    let name = &spec.name;
    let entries = spec
        .route_specs
        .iter()
        .enumerate()
        .map(|(index, entry)| serve::RouteSpec::new(index, entry, spec::Kind::Sync, ()))
        .collect::<Vec<_>>();
    let entries = &entries;
    let methods = dispatch::Methods::build(paths, spec);
    let connect = entries
        .iter()
        .fold(duplex::Connect::Disabled, |connect, item| {
            connect.register(item.entry)
        });
    let head = head::Head::build(paths, spec, &methods, entries, connect);
    let decode = decode::Decode::build(
        paths,
        spec,
        &methods,
        &head,
        entries,
        &syn::Lifetime::new("'d", proc_macro2::Span::call_site()),
    );
    let vis = &spec.vis;
    let state_ty = spec.state.ty();
    let schema = spec.route_plan.check_schema(paths, spec);
    let lives = &spec.state_generics.lifetimes;
    let decls = &spec.state_generics.parameters;
    let values = &spec.state_generics.arguments;
    let clauses = &spec.state_generics.predicates;
    let routes = &spec.route_bounds;
    let bounds = quote! {
        #( #clauses, )*
        #( #routes )*
    };
    let (args, router) = match &spec.state {
        spec::State::Empty(_) => (
            quote!(),
            quote! {
                #[derive(::core::clone::Clone, ::core::marker::Copy)]
                #vis struct #name(());

                impl #name {
                    #vis const fn new() -> Self {
                        #schema
                        Self(())
                    }
                }

                const _: () = ::core::assert!(::core::mem::size_of::<#name>() == 0);
            },
        ),
        spec::State::Bound(_) => {
            let decl = quote!(<#l_state, #( #lives: #l_state, )* #( #decls, )*>);
            let args = quote!(<#l_state, #( #lives, )* #( #values, )*>);
            let router = quote! {
                #[repr(transparent)]
                #vis struct #name #decl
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
                        #schema
                        Self { #f_state: #v_state }
                    }
                }
            };
            (args, router)
        }
    };
    let decoder_decl = match &spec.state {
        spec::State::Empty(_) => quote!(<'d>),
        spec::State::Bound(_) => quote!(<'d, #l_state, #( #lives: #l_state, )* #( #decls, )*>),
    };
    let decode_bounds = spec.decode_bounds(paths);
    let decoder = decode.implement(
        paths,
        &decoder_decl,
        quote!(#name #args where #decode_bounds),
    );
    let native = paths.h2().map(|h2| {
        let (definition, incoming) = super::task::body::sync(paths, spec, entries);
        let core = &paths.core;
        let state = match &spec.state {
            spec::State::Empty(_) => quote!(#core::manifold::EmptyState::REF),
            spec::State::Bound(_) => quote!(self.#f_state),
        };
        let methods = super::task::h2::sync(paths, spec, entries, &decode.head_ident, h2, &state);
        quote! {
            #definition
            impl #decoder_decl #h2::server::sync::Dispatch<'d> for #name #args
            where
                #bounds
                <Self as #core::decode::Decode<'d>>::Egress: 'd,
            {
                type Incoming = #incoming;
                #methods
            }
        }
    });

    quote! {
        #decoder
        #router
        #native
    }
}
