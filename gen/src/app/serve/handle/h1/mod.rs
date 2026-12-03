use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        serve::{flat, handle::{self, dispatch::Dispatch, head::Names}},
        spec::State,
    },
    handler::names,
    runtime::paths::Paths,
};

mod app;
pub(super) mod plan;
mod route;
mod output;

pub(in crate::app::serve) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &plan::H1Plan<'_, '_>,
    dispatch: &Dispatch,
    names: &Names,
    direct: &flat::Flat,
) -> TokenStream {
    let defs = &plan.state.definition;
    let output = output::build(paths, context, direct);
    let app_code = app::build(paths, context, plan, dispatch, names, direct);
    let body = quote! {
        #defs
        #output
        #app_code
    };
    if matches!(context.plan.spec.state, State::Value(_)) {
        body
    } else {
        let module = names::encoded("__sark_head", &context.name);
        let module = syn::Ident::new(&module.to_string().to_ascii_lowercase(), module.span());
        quote! {
            mod #module {
                use super::*;
                #body
            }
        }
    }
}
