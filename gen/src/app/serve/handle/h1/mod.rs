use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{flat, handle},
    runtime::paths::Paths,
};

mod app;
pub(super) mod plan;
mod route;
mod transaction;

pub(in crate::app::serve) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &plan::H1Plan<'_, '_>,
    dispatch: &handle::dispatch::Dispatch,
    selection: &handle::head::Names,
    direct: &flat::Flat,
) -> TokenStream {
    let definitions = &plan.state.definition;
    let transaction = transaction::build(paths, context, direct);
    let application = app::build(paths, context, plan, dispatch, selection, direct);
    let body = quote! {
        #definitions
        #transaction
        #application
    };
    if matches!(context.plan.spec.scope, crate::app::spec::StateScope::Value) {
        body
    } else {
        let module = crate::handler::names::encoded("__sark_head", &context.name);
        let module = syn::Ident::new(&module.to_string().to_ascii_lowercase(), module.span());
        quote! {
            mod #module {
                use super::*;
                #body
            }
        }
    }
}
