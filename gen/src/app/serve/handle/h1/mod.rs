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
    let module = crate::handler::names::encoded("__sark_head", &context.name);
    let module = syn::Ident::new(
        &module.to_string().to_ascii_lowercase(),
        module.span(),
    );
    let tx_name = context.plan.spec.state_generics.ident("__Transaction");
    let definitions = &plan.state.definition;
    let transaction = transaction::build(paths, context, plan, direct, &tx_name);
    let application = app::build(
        paths, context, plan, dispatch, selection, direct, &tx_name,
    );
    quote! {
        mod #module {
            use super::*;
            #definitions
            #transaction
            #application
        }
    }
}
