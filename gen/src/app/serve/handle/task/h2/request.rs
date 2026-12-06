use crate::{
    app::{
        route::Method,
        serve::{
            self, flat,
            handle::{
                self,
                task::{
                    h2::{Input, selected_parts},
                    handler,
                },
            },
        },
    },
    macros::tokens::local,
    runtime::paths::{Path, Paths},
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

pub(super) fn response_storage<'spec>(
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'spec, serve::Mode<'spec>>,
    key: &syn::Ident,
    app: &syn::Ident,
    storage: &syn::Ident,
) -> TokenStream {
    let h2 = &context.paths.h2;
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, turn] = names.idents(["__http_router", "__turn"]);
    let this = names.ident("__response_source");
    let [f_state, f_tasks, f_quotas] = ["state", "tasks", "quotas"].map(local);
    if let serve::Mode::Stream { task } = &item.mode {
        let task = serve::Task::new(item, task);
        if item.entry.method == Method::Head {
            return quote! {
                let #app = *#router.core.as_ref().project_ref().#f_state;
                let #storage = ();
            };
        }
        let case = flat::case(&flat::name(spec, true), &task.phase("Body"));
        let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
        quote! {
            let mut #this = #router.core.as_mut().project();
            let #app = *#this.#f_state;
            let #storage = #h2::server::task::raw::Streams {
                scope: #this.#f_tasks.as_mut().reborrow(), table: #router.registry, index: #router.index,
                quota: #quota,
                connection: #turn.owner, key: #key, parent: #turn.wake.into(), tag: #case::Value,
            };
        }
    } else {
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
    let phase = &def.phase;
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
        let schema = &plan.schema;
        let [open, done] = &plan.phases;
        let admitted = quote!([#phase::#open, #phase::#done]);
        let guard = plan.guard.as_ref().map(|guard| &guard.ty);
        let tags = if let Some(guard) = &plan.guard {
            let method = item.entry.method.http_token(paths);
            let [open, done] = &guard.phases;
            quote!(&const { #h2::server::task::raw::Guarded {
                method: &#method, waiting: [#phase::#open, #phase::#done], admitted: #admitted,
            } })
        } else {
            admitted
        };
        let execute = match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let src_slot = response_storage(context, item, &key, &app_v, &storage);
                let direct = names.ident("__direct");
                let codec = &plan.codec;
                let dispatch = if let Some(guard) = &guard {
                    quote!(#opening.buffered::<#schema, _, #route, #guard, #state, #phase, _>(
                        #head, #start, #tags, #direct, #app_v, #storage,
                    ))
                } else {
                    quote!(<Self as #h2::server::task::raw::Select<'d, #identity, 9>>::start::<
                        #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,
                        #schema, _, #route, #state, _, _, _, _,
                    >(#opening, #head, #start, #tags, #direct, #app_v, #storage))
                };
                quote! {
                    let #direct = #opening.turn.can_dispatch(#router, #opening.book, #opening.boundary())
                        .then_some(#permit);
                    let #start = match #opening.body::<#codec,true>(#length, <#route>::MAX_BODY) {
                        Ok(start) => start,
                        Err(code) => return Ok(::core::ops::ControlFlow::Break(code)),
                    };
                    let #key = #opening.key();
                    let #turn = &*#opening.turn;
                    #src_slot
                    unsafe { #dispatch }
                }
            }
            serve::Mode::Fiber {
                task,
                fiber: producer,
            } => {
                let task = serve::Task::new(item, task);
                let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
                let quota = task.quota_args();
                let handler = handler(paths, &this, producer.slot);
                let [f_ids, f_tasks] = ["ids", "tasks"].map(local);
                let codec = &plan.buffer;
                let (call, guard_t) = match &guard {
                    Some(guard) => (quote!(guarded), quote!(#guard,)),
                    None => (quote!(start), TokenStream::new()),
                };
                quote! {
                    let #start = match #opening.body::<#codec,true>(#length, <#route>::MAX_BODY) {
                        Ok(start) => start,
                        Err(code) => return Ok(::core::ops::ControlFlow::Break(code)),
                    };
                    let #this = #router.core.as_mut().project();
                    let #storage = #h2::server::task::raw::Streams {
                        scope: #this.#f_tasks.reborrow(), table: #router.registry, index: #router.index,
                        quota: #quotas, connection: #opening.turn.owner, key: #opening.key(),
                        parent: #opening.turn.wake.into(), tag: #case::Value,
                    };
                    unsafe { #opening.#call::<#schema, _, #guard_t #phase, _, #case, _, #state, _, #total, #quota>(
                        #head, #start, #this.#f_ids, #tags, #storage, #handler,
                    ) }
                }
            }
            serve::Mode::Duplex { .. } => match guard {
                Some(guard) => quote! {
                    let #this = *#router.core.as_ref().project_ref().#f_state;
                    unsafe { #opening.guard_duplex::<#schema,#guard,#state,#phase>(
                        #head, #length, #tags, #this,
                    ) }
                },
                None => quote! {
                    unsafe { #opening.duplex(#head, #length, #tags) }
                },
            },
        };
        leaves.push(execute);
    }
    let reject = quote! {
        let #key = #opening.key();
        let #boundary = #opening.boundary();
        #opening.book.reject_head::<#identity,Self,_,_>(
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
    let build_t = format_ident!("{}H2IncomingBuild", spec.name);
    let [input, build, ledger, this] = names.idents(["__input", "__build", "__ledger", "this"]);
    let [row, value] = names.idents(["__selected_row", "__selected_value"]);
    let conn = names.ident("__connection");
    let f_tasks = local("tasks");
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
        let task = serve::Task::new(item, task);
        let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
        let quota = task.quota_args();
        let handler = handler(paths, &this, producer.slot);
        let schema = &plan.schema;
        let codec = &plan.codec;
        let [open, finished] = &plan.phases;
        let open_i = selected_parts(spec, &input, &open.ty);
        let done_i = selected_parts(spec, &input, &finished.ty);
        arms.extend(quote!{
            #build_t::#open=>{
                #open_i
                let #this=#router.core.as_mut().project();
                let #storage = #h2::server::task::raw::Streams {
                        scope: #this.#f_tasks.reborrow(), table: #router.registry, index: #router.index,
                        quota: #quotas, connection: #turn.owner, key: #row.key(),
                        parent: #turn.wake.into(), tag: #case::Value,
                    };
                unsafe{<Self as #h2::server::task::raw::Worker<'d,#identity>>::open::<_,#schema,#codec,#phase,_,_,_,#case,true>(
                    #row,#value,#ledger,#conn,#storage,#turn.mode)};
                #core::manifold::schedule::ControlTurn::idle()
            }
            #build_t::#finished=>{
                #done_i
                let #this=#router.core.as_mut().project();
                let #storage = #h2::server::task::raw::Streams {
                        scope: #this.#f_tasks.reborrow(), table: #router.registry, index: #router.index,
                        quota: #quotas, connection: #turn.owner, key: #row.key(),
                        parent: #turn.wake.into(), tag: #case::Value,
                    };
                unsafe{#storage.finished::<Self::Incoming,#schema,#codec,#phase,_,_,_,_,_,_,#quota,true>(
                    #row,#value,#ledger,#conn,
                    #handler,#turn.mode)}
            }
        });
    }
    quote! {
        let #build = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        ).cast::<#build_t>();
        match unsafe { #build.as_ptr().read() } { #arms }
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
    let [router, current] = names.idents(["__http_router", "__current"]);
    let turn = quote!(#current.turn);
    let core = &paths.core;
    let identity = names.ident("__ID");
    let storage = names.ident("__storage");
    let state = spec.state.ty();
    let phase = &def.phase;
    let guard_ty = format_ident!("{}H2IncomingGuarded", spec.name);
    let [guarded, this] = names.idents(["__guarded", "this"]);
    let input = quote!(#current.row);
    let ledger = quote!(#current.ledger);
    let conn = quote!(#current.native);
    let loan = quote!(#h2::server::task::raw::Input { native: &mut *#conn, turn: &mut *#turn, ..#current });
    let [f_state, f_ids, f_tasks] = ["state", "ids", "tasks"].map(local);
    let total = context.plan.quotas.len();
    let quotas = super::quotas(total, &this);
    let mut arms = TokenStream::new();
    for plan in &def.routes {
        let item = plan.item;
        let Some(guard) = &plan.guard else {
            continue;
        };
        let schema = &plan.schema;
        let method = item.entry.method.http_token(paths);
        let codec = &plan.buffer;
        let guard_t = &guard.ty;
        for ((variant, next), done) in guard.phases.iter().zip(&plan.phases).zip([false, true]) {
            let terminal = match &item.mode {
                serve::Mode::Fiber {
                    task,
                    fiber: producer,
                } => {
                    let owner_c = &plan.codec;
                    if done {
                        let task = serve::Task::new(item, task);
                        let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
                        let quota = task.quota_args();
                        let handler = handler(paths, &this, producer.slot);
                        quote! {
                                let #this=#router.core.as_mut().project();
                                let #storage = #h2::server::task::raw::Streams {
                            scope: #this.#f_tasks.reborrow(), table: #router.registry, index: #router.index,
                            quota: #quotas, connection: #turn.owner, key: #input.key(),
                            parent: #turn.wake.into(), tag: #case::Value,
                        };
                                unsafe{<Self as #h2::server::task::raw::Worker<'d,#identity>>::guard_end::<#schema,#owner_c,#guard_t,#phase,_,_,#case,_,#state,_,_,_,_,#total,#quota>(
                                    #loan,&#method,#this.#f_ids,#phase::#next,#storage,#handler)}
                            }
                    } else {
                        quote! {
                            let #this=#router.core.as_ref().project_ref();
                            (unsafe{<Self as #h2::server::task::raw::Worker<'d,#identity>>::guard_open::<#schema,#owner_c,#guard_t,#state,#phase,_,_,_,_>(
                                #loan,&#method,#this.#f_state,&#this.#f_ids,#phase::#next)},#core::manifold::schedule::ControlTurn::idle())
                        }
                    }
                }
                serve::Mode::Sync | serve::Mode::Stream { .. } => {
                    let call = if done {
                        quote! {unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::guard_end::<#schema, #codec, #guard_t, #state, #phase, _, _, _, _, _>(
                        #input,&#method,#phase::#next,#this,#ledger,#conn,#turn)}}
                    } else {
                        quote! {(unsafe{<#core::body::flow::raw::Receiver<'d, #codec, ::core::convert::Infallible, ::core::convert::Infallible> as #h2::server::response::guard::raw::Guarded>::guard_open::<Self::Incoming, #schema, #guard_t, #state, #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, _, _, _, _, _, _>(
                        #input,&#method,#phase::#next,#this,#ledger,#conn,#turn)},
                        #core::manifold::schedule::ControlTurn::idle())}
                    };
                    quote! {let #this=*#router.core.as_ref().project_ref().#f_state;#call}
                }
                serve::Mode::Duplex { .. } => {
                    quote! {let #this=*#router.core.as_ref().project_ref().#f_state;
                    (unsafe{<#h2::conn::event::raw::Buf<'d> as #h2::server::response::guard::raw::Guarded>::check_duplex::<Self::Incoming, #schema, #guard_t, #state, #phase, _, _, _, _, _>(
                        #input,&#method,#this,#phase::#next,#ledger,#conn,#turn)},
                        #core::manifold::schedule::ControlTurn::idle())}
                }
            };
            arms.extend(quote!(#guard_ty::#variant=>{#terminal}));
        }
    }
    quote! {
        let #guarded = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        ).cast::<#guard_ty>();
        match unsafe { #guarded.as_ptr().read() } { #arms }
    }
}
