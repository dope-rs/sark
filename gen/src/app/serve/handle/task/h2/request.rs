use crate::{
    app::{
        route::Method,
        serve::{
            self, flat,
            handle::{
                self,
                task::{
                    h2::{Input, streams},
                    handler,
                },
            },
        },
    },
    macros::tokens::local,
    runtime::paths::{Path, Paths},
};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn response_storage<'spec>(
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'spec, serve::Mode<'spec>>,
    key: &impl quote::ToTokens,
    app: &syn::Ident,
    storage: &syn::Ident,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, turn] = names.idents(["__http_router", "__turn"]);
    let this = names.ident("__response_source");
    if let serve::Mode::Stream { task } = &item.mode
        && item.entry.method != Method::Head
    {
        let f_quotas = local("quotas");
        let task = serve::Task::new(item, task);
        let case = flat::case(&flat::name(spec, true), &task.phase("Body"));
        let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
        streams(
            context.paths,
            [&router, &this, storage],
            &turn,
            key,
            &case,
            &quota,
            Some(app),
        )
    } else {
        let f_state = local("state");
        quote! {
            let #app = *#router.core.as_ref().project_ref().#f_state;
            let #storage = ();
        }
    }
}

pub(super) fn task_begin(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
    def: &Input<'_>,
) -> (Vec<TokenStream>, TokenStream) {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, turn, permit, opening, start] = names.idents([
        "__http_router",
        "__turn",
        "__permit",
        "__opening",
        "__start",
    ]);
    let state = spec.state.ty();
    let lanes = super::lanes(h2);
    let [head, length, boundary, key, code, this] = names.idents([
        "__head",
        "__content_length",
        "__boundary",
        "__key",
        "__head_status",
        "this",
    ]);
    let [app_v, storage] = names.idents(["__app", "__storage"]);
    let f_state = local("state");
    let identity = names.ident("__ID");
    let total = context.plan.quotas.len();
    let quotas = super::quotas(total, &this);
    let mut leaves = Vec::new();
    for plan in &def.routes {
        let item = plan.item;
        let route = &item.entry.route;
        let schema = &item.schema;
        let index = plan.row.case;
        let guard = plan.guard.as_ref();
        let execute = match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let src_slot =
                    response_storage(context, item, &quote!(#opening.key()), &app_v, &storage);
                let direct = names.ident("__direct");
                let codec = &plan.codec;
                let method = item.entry.method.response(paths);
                let dispatch = if let Some(guard) = guard {
                    let wait = guard.row.case;
                    let check = &guard.ty;
                    let verb = item.entry.method.http_token(paths);
                    quote!(#opening.buffered::<#route, #check, #state, _, { #method as ::core::primitive::u8 }, #index, #wait>(
                        #head, #start, &#verb, #direct, #app_v, #storage,
                    ))
                } else {
                    quote!(<Self as #h2::server::task::run::Select<'d, #identity, #lanes>>::start::<
                        #route, #state, _, _, _, { #method as ::core::primitive::u8 }, #index,
                    >(#opening, #head, #start, #direct, #app_v, #storage))
                };
                quote! {
                    let #direct = #opening.dispatch(#router, #permit);
                    let #start = match #opening.body::<#codec,true>(#length, <#route>::MAX_BODY) {
                        Ok(start) => start,
                        Err(code) => return Ok(::core::ops::ControlFlow::Break(code)),
                    };
                    let #turn = &*#opening.turn;
                    #src_slot
                    #dispatch
                }
            }
            serve::Mode::Fiber {
                task,
                fiber: producer,
            } => {
                let (case, quota) = serve::Task::new(item, task).future(spec);
                let handler = handler(paths, &this, producer.slot);
                let f_ids = local("ids");
                let turn = quote!(#opening.turn);
                let key = quote!(#opening.key());
                let streams = streams(
                    paths,
                    [&router, &this, &storage],
                    turn,
                    key,
                    &case,
                    &quotas,
                    None,
                );
                let codec = &plan.buffer;
                let (call, guard_t, wait, method) = if let Some(guard) = guard {
                    let wait = guard.row.case;
                    let check = &guard.ty;
                    let verb = item.entry.method.http_token(paths);
                    (
                        quote!(guarded),
                        quote!(#check,),
                        quote!(,#wait),
                        quote!(&#verb,),
                    )
                } else {
                    (
                        quote!(start),
                        TokenStream::new(),
                        TokenStream::new(),
                        TokenStream::new(),
                    )
                };
                quote! {
                    let #start = match #opening.body::<#codec,true>(#length, <#route>::MAX_BODY) {
                        Ok(start) => start,
                        Err(code) => return Ok(::core::ops::ControlFlow::Break(code)),
                    };
                    #streams
                    #opening.#call::<#schema, #guard_t _, #case, _, #state, _, #total, #quota, #index #wait>(
                        #head, #start, #this.#f_ids, #method #storage, #handler,
                    )
                }
            }
            serve::Mode::Duplex { .. } => {
                if let Some(guard) = guard {
                    let check = &guard.ty;
                    let waiting = guard.row.case;
                    let method = item.entry.method.http_token(paths);
                    quote! {
                        let #this = *#router.core.as_ref().project_ref().#f_state;
                        #opening.guard_duplex::<#schema,#check,#state,#index,#waiting>(
                            #head, #length, &#method, #this,
                        )
                    }
                } else {
                    quote!(#opening.duplex::<_, #index>(#head, #length))
                }
            }
        };
        leaves.push(execute);
    }
    let reject = quote! {
        let #key = #opening.key();
        let #boundary = #opening.boundary();
        #opening.book.reject_head::<#identity,Self,_>(
            #router,#opening.native,#key,#boundary,#code,#opening.turn,
        );
        ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(()))
    };
    (leaves, reject)
}

pub(super) fn task_poll(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    def: &Input<'_>,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, turn] = names.idents(["__http_router", "__turn"]);
    let core = &paths.core;
    let h2 = &paths.h2;
    let identity = names.ident("__ID");
    let storage = names.ident("__storage");
    let phase = &def.phase;
    let [input, ledger, this] = names.idents(["__input", "__ledger", "this"]);
    let [row, value] = names.idents(["__selected_row", "__selected_value"]);
    let conn = names.ident("__connection");
    let quotas = super::quotas(context.plan.quotas.len(), &this);
    let mut arms = TokenStream::new();
    for plan in &def.routes {
        let item = plan.item;
        let serve::Mode::Fiber {
            task,
            fiber: producer,
        } = &item.mode
        else {
            continue;
        };
        let (case, quota) = serve::Task::new(item, task).future(spec);
        let handler = handler(paths, &this, producer.slot);
        let schema = &item.schema;
        let open = &plan.row.open;
        let Some(finished) = &plan.row.done else {
            unreachable!("build")
        };
        let index = plan.row.case;
        let key = quote!(#input.key());
        let streams = streams(
            paths,
            [&router, &this, &storage],
            &turn,
            key,
            &case,
            &quotas,
            None,
        );
        arms.extend(quote! {
            #phase::#open(_) => {
                #streams
                <Self as #h2::server::task::run::Worker<'d,#identity>>::open::<_,#schema,_,_,_,#case,#index>(
                    #input, #ledger, #conn, #storage, #turn.mode,
                );
                #core::manifold::schedule::ControlTurn::idle()
            }
            #phase::#finished(_) => {
                #streams
                let (#phase::#finished(#value), #row) = #input.take() else {
                    ::core::unreachable!("build")
                };
                #storage.finished::<_,#schema,_,_,_,_,_,_,#quota,#index>(
                    #row, #value, #ledger, (#conn, #turn.mode), #handler,
                )
            }
        });
    }
    if arms.is_empty() {
        return quote!(::core::unreachable!("build"));
    }
    quote! {
        match #input.get() {
            #arms
            _ => ::core::unreachable!("build"),
        }
    }
}

pub(super) fn task_guard(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
    def: &Input<'_>,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, current, key] = names.idents(["__http_router", "__current", "__key"]);
    let origin = names.ident("__Origin");
    let turn = quote!(#current.turn);
    let core = &paths.core;
    let identity = names.ident("__ID");
    let storage = names.ident("__storage");
    let state = spec.state.ty();
    let phase = &def.phase;
    let [row, value, this] = names.idents(["__selected_row", "__selected_value", "this"]);
    let ledger = quote!(#current.ledger);
    let conn = quote!(#current.native);
    let [f_state, f_ids] = ["state", "ids"].map(local);
    let total = context.plan.quotas.len();
    let quotas = super::quotas(total, &this);
    let worker = quote!(<Self as #h2::server::task::run::Worker<'d,#identity>>);
    let idle = quote!(#core::manifold::schedule::ControlTurn::idle());
    let mut arms = TokenStream::new();
    for plan in &def.routes {
        let Some(guard) = &plan.guard else {
            continue;
        };
        let item = plan.item;
        let schema = &item.schema;
        let method = item.entry.method.http_token(paths);
        let guard_t = &guard.ty;
        let open = &guard.row.open;
        let index = plan.row.case;
        let check = quote!(#h2::server::response::guard::Selection { row: #row, input: #value });
        let app = quote!(*#router.core.as_ref().project_ref().#f_state);
        let start = match &item.mode {
            serve::Mode::Fiber { .. } => quote! {
                let #this = #router.core.as_ref().project_ref();
                (#worker::guard_open::<#schema,#guard_t,#state,_,_,#index>(
                    #check, &#method, *#this.#f_state, #this.#f_ids,
                    (#ledger, #conn, #turn),
                ), #idle)
            },
            serve::Mode::Sync | serve::Mode::Stream { .. } => quote! {
                (#check.open::<#guard_t,#state,_,#index>(
                    &#method, #app, #ledger, #conn, #turn,
                ), #idle)
            },
            serve::Mode::Duplex { .. } => quote! {
                (#check.duplex::<#guard_t,#state,_,#index>(
                    &#method, #app, #conn, #turn,
                ), #idle)
            },
        };
        arms.extend(quote!( (#phase::#open(#value), #row) => { #start } ));
        let Some(end) = &guard.row.done else {
            continue;
        };
        let terminal = if let serve::Mode::Fiber { task, fiber } = &item.mode {
            let (case, quota) = serve::Task::new(item, task).future(spec);
            let handler = handler(paths, &this, fiber.slot);
            let streams = streams(
                paths,
                [&router, &this, &storage],
                &turn,
                &key,
                &case,
                &quotas,
                None,
            );
            quote! {
                #streams
                #worker::guard_end::<#schema,#guard_t,_,_,#case,_,#state,_,_,#total,#quota,#index>(
                    #check, &#method, #this.#f_ids, #storage,
                    #handler, (#ledger, #conn, #turn),
                )
            }
        } else {
            quote! {
                <Self::Incoming<#origin> as #h2::server::task::run::Incoming<'d>>::guard_end::<#schema,#guard_t,#state,_,_,#index>(
                    #check, &#method, #app, (#ledger, #conn, #turn),
                )
            }
        };
        arms.extend(quote!( (#phase::#end(#value), #row) => { #terminal } ));
    }
    if arms.is_empty() {
        return quote!(::core::unreachable!("guard"));
    }
    quote! {
        match #current.row.take() {
            #arms
            _ => ::core::unreachable!("guard"),
        }
    }
}
