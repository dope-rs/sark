use crate::{
    app::{
        route::Method,
        serve::{
            self, flat,
            handle::{
                self, head,
                task::{
                    body,
                    h2::{find_case, input::task_input, product, selected_parts},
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
    let [router, turn] = names.locals(["__http_router", "__turn"]);
    let this = names.local("__response_source");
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
    parser: &head::Head,
    h2: &Path,
    planned: bool,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, turn, permit, opening, start] = names.locals([
        "__http_router",
        "__turn",
        "__permit",
        "__opening",
        "__start",
    ]);
    let core = &paths.core;
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let [head, length, boundary, key, code, this] = names.locals([
        "__head",
        "__content_length",
        "__boundary",
        "__key",
        "__head_status",
        "this",
    ]);
    let [app_v, storage] = names.locals(["__app", "__storage"]);
    let f_state = local("state");
    let identity = names.ident("__ID");
    let total = context.plan.quotas.len();
    let quotas = super::quotas(total, &this);
    let mut leaves = Vec::new();
    for item in &context.plan.entries {
        let route = &item.entry.route;
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let guard = handle::guard_type(&item.entry.guards);
        let method = item.entry.method.http_token(paths);
        let g_open = format_ident!("{}GuardedOpen", item.prepared);
        let g_finish = format_ident!("{}GuardedClosed", item.prepared);
        let guarded = quote!([#phase::#g_open, #phase::#g_finish]);
        let tags = |open: &syn::Ident, done: &syn::Ident| {
            let admitted = quote!([#phase::#open, #phase::#done]);
            if guard.is_some() {
                quote!(&const { #h2::server::task::raw::Guarded {
                    method: &#method, waiting: #guarded, admitted: #admitted,
                } })
            } else {
                admitted
            }
        };
        let execute = match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let open = format_ident!("{}Open", item.prepared);
                let ready = format_ident!("{}Ready", item.prepared);
                let src_slot = response_storage(context, item, &key, &app_v, &storage);
                let direct = names.local("__direct");
                let codec = quote!(<#schema as #core::route::Schema>::Body);
                let tags = tags(&open, &ready);
                let dispatch = if let Some(guard) = &guard {
                    quote!(#opening.guarded_buffered::<#schema, _, #route, #guard, #state, #phase, _>(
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
                let handler = super::super::handler(paths, &this, producer.slot);
                let [f_ids, f_tasks] = ["ids", "tasks"].map(local);
                let open = format_ident!("{}Open", item.prepared);
                let finished = format_ident!("{}Build", item.prepared);
                let codec = quote!(<<#schema as #core::route::Own<'d, ::core::convert::Infallible, ::core::convert::Infallible>>::Codec as #core::body::flow::raw::Codec<'d>>::Buffer);
                let tags = tags(&open, &finished);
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
            serve::Mode::Duplex { .. } => {
                let open = format_ident!("{}Open", item.prepared);
                let finished = format_ident!("{}Closed", item.prepared);
                match guard {
                    Some(guard) => quote! {
                        let #this = *#router.core.as_ref().project_ref().#f_state;
                        unsafe { #opening.guarded_duplex::<#schema,#guard,#state,#phase>(
                            #head, &#method, #length,
                            [#phase::#open, #phase::#finished], #guarded, #this,
                        ) }
                    },
                    None => quote! {
                        unsafe { #opening.duplex(
                            #head, #length,
                            [#phase::#open, #phase::#finished],
                        ) }
                    },
                }
            }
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
    Ok(parser.parse(
        paths,
        spec,
        &context.plan.entries,
        planned,
        Some((&leaves, &reject)),
    ))
}

pub(super) fn task_poll(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, turn] = names.locals(["__http_router", "__turn"]);
    let core = &paths.core;
    let h2 = &paths.h2;
    let identity = names.ident("__ID");
    let storage = names.local("__storage");
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let build_t = format_ident!("{}H2IncomingBuild", spec.name);
    let (def, _) = task_input(paths, context)?;
    let [input, build, ledger, this] = names.locals(["__input", "__build", "__ledger", "this"]);
    let [row, value] = names.locals(["__selected_row", "__selected_value"]);
    let conn = names.local("__connection");
    let f_tasks = local("tasks");
    let quotas = super::quotas(context.plan.quotas.len(), &this);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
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
        let handler = super::super::handler(paths, &this, producer.slot);
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let codec = quote!(<#schema as #core::route::Own<'d,::core::convert::Infallible,::core::convert::Infallible>>::Codec);
        let open = format_ident!("{}Open", item.prepared);
        let finished = format_ident!("{}Build", item.prepared);
        let open_l = product(&def, find_case(&def, &open)?);
        let done_l = product(&def, find_case(&def, &finished)?);
        let open_i = selected_parts(spec, &input, &quote!(#open_l));
        let done_i = selected_parts(spec, &input, &quote!(#done_l));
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
    Ok(quote! {
        let #build = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        ).cast::<#build_t>();
        match unsafe { #build.as_ptr().read() } { #arms }
    })
}

pub(super) fn task_guard(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, current] = names.locals(["__http_router", "__current"]);
    let turn = quote!(#current.turn);
    let core = &paths.core;
    let identity = names.ident("__ID");
    let storage = names.local("__storage");
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let guard_ty = format_ident!("{}H2IncomingGuarded", spec.name);
    let [guarded, this] = names.locals(["__guarded", "this"]);
    let input = quote!(#current.row);
    let ledger = quote!(#current.ledger);
    let conn = quote!(#current.native);
    let loan = quote!(#h2::server::task::raw::Input { native: &mut *#conn, turn: &mut *#turn, ..#current });
    let [f_state, f_ids, f_tasks] = ["state", "ids", "tasks"].map(local);
    let total = context.plan.quotas.len();
    let quotas = super::quotas(total, &this);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let Some(guard) = handle::guard_type(&item.entry.guards) else {
            continue;
        };
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let method = item.entry.method.http_token(paths);
        let codec = body::codec(
            paths,
            &schema,
            &quote!(::core::convert::Infallible),
            &quote!(::core::convert::Infallible),
            item.kind,
            true,
        );
        for done in [false, true] {
            let variant = format_ident!(
                "{}{}",
                item.prepared,
                if done { "GuardedClosed" } else { "GuardedOpen" }
            );
            let terminal = match &item.mode {
                serve::Mode::Fiber {
                    task,
                    fiber: producer,
                } => {
                    let receive =
                        format_ident!("{}{}", item.prepared, if done { "Build" } else { "Open" });
                    let owner_c = quote!(<#schema as #core::route::Own<'d,::core::convert::Infallible,::core::convert::Infallible>>::Codec);
                    if done {
                        let task = serve::Task::new(item, task);
                        let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
                        let quota = task.quota_args();
                        let handler = super::super::handler(paths, &this, producer.slot);
                        quote! {
                                let #this=#router.core.as_mut().project();
                                let #storage = #h2::server::task::raw::Streams {
                            scope: #this.#f_tasks.reborrow(), table: #router.registry, index: #router.index,
                            quota: #quotas, connection: #turn.owner, key: #input.key(),
                            parent: #turn.wake.into(), tag: #case::Value,
                        };
                                unsafe{<Self as #h2::server::task::raw::Worker<'d,#identity>>::guard_end::<#schema,#owner_c,#guard,#phase,_,_,#case,_,#state,_,_,_,_,#total,#quota>(
                                    #loan,&#method,#this.#f_ids,#phase::#receive,#storage,#handler)}
                            }
                    } else {
                        quote! {
                            let #this=#router.core.as_ref().project_ref();
                            (unsafe{<Self as #h2::server::task::raw::Worker<'d,#identity>>::guard_open::<#schema,#owner_c,#guard,#state,#phase,_,_,_,_>(
                                #loan,&#method,#this.#f_state,&#this.#f_ids,#phase::#receive)},#core::manifold::schedule::ControlTurn::idle())
                        }
                    }
                }
                serve::Mode::Sync | serve::Mode::Stream { .. } => {
                    let next =
                        format_ident!("{}{}", item.prepared, if done { "Ready" } else { "Open" });
                    let call = if done {
                        quote! {unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::guard_end::<#schema, #codec, #guard, #state, #phase, _, _, _, _, _>(
                        #input,&#method,#phase::#next,#this,#ledger,#conn,#turn)}}
                    } else {
                        quote! {(unsafe{<#core::body::flow::raw::Receiver<'d, #codec, ::core::convert::Infallible, ::core::convert::Infallible> as #h2::server::response::guard::raw::Guarded>::guard_open::<Self::Incoming, #schema, #guard, #state, #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, _, _, _, _, _, _>(
                        #input,&#method,#phase::#next,#this,#ledger,#conn,#turn)},
                        #core::manifold::schedule::ControlTurn::idle())}
                    };
                    quote! {let #this=*#router.core.as_ref().project_ref().#f_state;#call}
                }
                serve::Mode::Duplex { .. } => {
                    let next =
                        format_ident!("{}{}", item.prepared, if done { "Closed" } else { "Open" });
                    quote! {let #this=*#router.core.as_ref().project_ref().#f_state;
                    (unsafe{<#h2::conn::event::raw::Buf<'d> as #h2::server::response::guard::raw::Guarded>::check_duplex::<Self::Incoming, #schema, #guard, #state, #phase, _, _, _, _, _>(
                        #input,&#method,#this,#phase::#next,#ledger,#conn,#turn)},
                        #core::manifold::schedule::ControlTurn::idle())}
                }
            };
            arms.extend(quote!(#guard_ty::#variant=>{#terminal}));
        }
    }
    Ok(quote! {
        let #guarded = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        ).cast::<#guard_ty>();
        match unsafe { #guarded.as_ptr().read() } { #arms }
    })
}
