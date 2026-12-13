use crate::{
    app::{
        inputs,
        route::plan::tree,
        serve::{
            Mode, RouteSpec,
            flat::{self, Flat},
            handle::{
                Context,
                h1::{
                    app::chunk::headers::{head_entries, response_storage},
                    plan::{H1Plan, Layouts, Wait},
                },
                head::target,
            },
            task::Task,
        },
    },
    macros::tokens,
    runtime::paths::Paths,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::collections::BTreeMap;

fn resume(
    context: &Context<'_, '_, '_>,
    direct: &Flat,
    index: usize,
    item: &RouteSpec<'_, Mode<'_>>,
    row: &Layouts,
    wait: Wait,
) -> TokenStream {
    let paths = context.paths;
    let names = &context.plan.spec.state_generics;
    let h1 = &paths.h1;
    let core = &paths.core;
    let serve = quote!(#h1::session::serve);
    let [selected, progress, input, turn, body, ingress, frame] = names.idents([
        "__selected_input",
        "__progress",
        "input",
        "turn",
        "__body",
        "__ingress",
        "__frame",
    ]);
    let [life, native, this] = names.idents(["lifecycle", "native", "this"]);
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let env = names.lifetime("env");
    let args = quote!(#env, 'd, #identity, #wire, #mode, #index);
    let head = quote!(<Self as #serve::Head<#args>>);
    let task = quote!(<Self as #serve::Task<#args>>);
    let scope = quote!(#serve::RequestScope::new(#turn, #life));
    let fixed = match wait {
        Wait::Input(fixed) => fixed,
        Wait::Work(fixed) => {
            let path = &row.input[usize::from(fixed)];
            return quote!(#serve::Input::work::<Self, _, _, #path, _, _, _, _, _, _, _>(
                #selected, #input, #scope, #native
            ));
        }
        Wait::Finish(buffered) => {
            let method = if buffered {
                quote!(buffered)
            } else {
                quote!(finish)
            };
            return quote!(#task::#method(self.as_mut(), #selected, #input, #scope, #native));
        }
    };
    let codec = &row.codec;
    let field = if fixed { quote!(#frame) } else { quote!(_) };
    let receive = if fixed {
        quote!(#frame.resume::<#codec>(
            #input.as_ref(), #body.declared(), &mut #body.scan, #ingress, &mut #turn.receive.ranges,
        ))
    } else {
        quote!(#turn.receive.chunked.resume::<#codec>(
            #input.as_ref(), #head::LIMIT.chunked(), &mut #body.scan, #ingress, &mut #turn.receive.ranges,
        ))
    };
    let call = if let Mode::Fiber { fiber, .. } = &item.mode {
        let (extent, parser) = if fixed {
            (
                quote!(::core::num::NonZero<usize>),
                quote!(#h1::wire::read::Fixed),
            )
        } else {
            (quote!(usize), quote!(()))
        };
        let method = if matches!(fiber.body, inputs::Body::Discarded) {
            quote!(discard::<#extent, #parser, _, _, _>)
        } else {
            let build = matches!(fiber.body, inputs::Body::Json);
            let work = &row.work[usize::from(fixed)];
            let done = &row.finish;
            quote!(resume::<#build, #extent, #parser, _, #work, #done, _, _>)
        };
        quote!(#task::#method(self.as_mut(), #selected, #progress, #input, #scope, #native))
    } else {
        let state = tokens::local("state");
        let (planargs, storage, output) = if let Mode::Duplex { family } = &item.mode {
            let family = family.index();
            (
                quote!(true, 0, #family, true),
                TokenStream::new(),
                quote!(#serve::Resources { app: *#this.#state, gzip: (), stream: (), quota: [] }),
            )
        } else {
            let task = match &item.mode {
                Mode::Stream { task } => Some(Task::new(item, task)),
                _ => None,
            };
            let (polled, reserve, quota, storage, gzip) =
                response_storage(context, direct, item, task);
            (
                quote!(#polled, _, 0, false),
                storage,
                quote!(#serve::Resources { app: *#this.#state, gzip: #gzip, stream: #reserve, quota: #quota }),
            )
        };
        let mutable = (!storage.is_empty()).then(|| quote!(mut));
        quote! {
            let #mutable #this = self.as_mut().project();
            #storage
            #head::respond::<#planargs, _, _, _, _, _, _, _, _>(
                #selected, #progress, #input, #scope, #output, #native
            )
        }
    };
    quote! {
        let mut #selected = #selected;
        let #progress = {
            let #core::o3::mem::slot::Product {
                head: #core::o3::mem::slot::Product { body: #body, .. },
                body: (#ingress, (_, #field)), ..
            } = #selected.get_mut();
            #receive
        };
        #call
    }
}

pub(super) fn arms(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    direct: &Flat,
) -> [TokenStream; 3] {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let path = format_ident!("{}HeadPath", context.plan.spec.name);
    let h1 = &paths.h1;
    let params = names.ident("params");
    let [stage, fields] = names.idents(["__head_stage", "__query_fields"]);
    let http = &paths.http;
    let [input, line] = names.idents(["input", "line"]);
    let proof = tokens::local("__proof");
    let mut fresh = TokenStream::new();
    let mut cases = BTreeMap::new();
    let mut receive = Vec::new();
    for (index, item, row) in plan.heads() {
        let variant = &item.prepared;
        let request = &item.schema;
        let take = if target::is_scalar(item.entry) {
            quote! {
                let (#params, #fields) = match #stage {
                    ::core::ops::ControlFlow::Continue((_, #params, _)) =>
                        (*#params, #h1::session::serve::Query::default()),
                    ::core::ops::ControlFlow::Break(query) =>
                        ((), #h1::session::serve::Query::ready(
                            <<#request as #core::route::Schema>::Head as #core::request::binding::Compressed<#request>>::query_fields(query),
                        )),
                };
            }
        } else {
            quote! {
                let (_, #params, _) = #stage;
                let #params = *#params;
                let #fields = #h1::session::serve::Query::default();
            }
        };
        let pattern = quote!(#path::#variant(#stage));
        let fresh_e = head_entries(paths, context, index, item);
        if !context.plan.spec.route_plan.has_params(index) {
            let (open, reader, close) = if target::is_scalar(item.entry) {
                let query = item.entry.request.query;
                (
                    quote!(let mut #fields = #h1::session::serve::Eager::<#request, #query>(
                        #h1::session::serve::Query::default(),
                    );),
                    quote!(::core::option::Option::Some(&mut #fields)),
                    quote!(let #fields = #fields.0;),
                )
            } else {
                (
                    TokenStream::new(),
                    quote!(::core::option::Option::<&mut ::core::convert::Infallible>::None),
                    quote!(let #fields = #h1::session::serve::Query::default();),
                )
            };
            let arm = quote! {
                match #proof {
                    #http::h1::head::line::Delimiter::Space(proof) => {
                        if let ::core::option::Option::Some(#line) = proof.matched() {
                            let #params = ();
                            let #fields = #h1::session::serve::Query::default();
                            #fresh_e
                        }
                    }
                    #http::h1::head::line::Delimiter::Query(proof) => {
                        #open
                        if let ::core::option::Option::Some(#line) = proof.queried(#reader) {
                            #close
                            let #params = ();
                            #fresh_e
                        }
                    }
                }
            };
            cases.insert(index, arm);
        }
        fresh.extend(quote!(#pattern => { #take #fresh_e },));
        for wait in row.waits.into_iter().flatten() {
            receive.push(resume(context, direct, index, item, row, wait));
        }
    }
    let exact = tree::line(&context.plan.spec.route_plan, paths, &input, &cases);
    let receive = if receive.is_empty() {
        TokenStream::new()
    } else {
        let selected = names.ident("__selected_input");
        flat::dispatch(&quote!(#core::o3::base::Either), &selected, &receive)
    };
    [fresh, exact, receive]
}
