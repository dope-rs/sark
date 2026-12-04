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
    h2: &Path,
    key: &syn::Ident,
    registry: &syn::Ident,
    index: &syn::Ident,
    app: &syn::Ident,
    storage: &syn::Ident,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let this = names.local("__response_source");
    let [f_state, f_tasks, f_quotas] = ["state", "tasks", "quotas"].map(local);
    if let serve::Mode::Stream { task } = &item.mode {
        let task = serve::Task::new(item, task);
        if item.entry.method == Method::Head {
            return quote! {
                let #app = *self.as_ref().project_ref().#f_state;
                let #storage = ();
            };
        }
        let case = flat::case(&flat::name(spec, true), &task.phase("Body"));
        let (_, quota) = flat::quota(context.exec.queued_quota(task), quote!(#this.#f_quotas));
        quote! {
            let mut #this = self.as_mut().project();
            let #app = *#this.#f_state;
            let #storage = #h2::server::task::raw::Streams {
                scope: #this.#f_tasks.as_mut().scope(), table: #registry, index: #index,
                quota: #quota,
                connection: #turn.owner, key: #key, parent: #turn.wake.into(), tag: #case::Value,
            };
        }
    } else {
        quote! {
            let #app = *self.as_ref().project_ref().#f_state;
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
    let turn = names.local("__turn");
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let [head, length, boundary, book, conn, key, code, this] = names.locals([
        "__head",
        "__content_length",
        "__boundary",
        "__book",
        "__connection",
        "__key",
        "__head_status",
        "this",
    ]);
    let [tasks, index, limits, requests, account, app_v, storage] = names.locals([
        "__registry",
        "__index",
        "__limits",
        "__requests",
        "__account",
        "__app",
        "__storage",
    ]);
    let f_state = local("state");
    let identity = names.ident("__ID");
    let mut leaves = Vec::new();
    for item in &context.plan.entries {
        let route = &item.entry.route;
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let guard = handle::guard_type(&item.entry.guards);
        let method = item.entry.method.http_token(paths);
        let g_open = format_ident!("{}GuardedOpen", item.prepared);
        let g_finish = format_ident!("{}GuardedClosed", item.prepared);
        let guarded = quote!([#phase::#g_open, #phase::#g_finish]);
        let execute = match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let open = format_ident!("{}Open", item.prepared);
                let ready = format_ident!("{}Ready", item.prepared);
                let src_slot =
                    response_storage(context, item, h2, &key, &tasks, &index, &app_v, &storage);
                let (call, guard_t, guard_a) = match guard {
                    Some(guard) => (quote!(guarded), quote!(#guard,), quote!(&#method,)),
                    None => (quote!(start), TokenStream::new(), TokenStream::new()),
                };
                let guard_k = (!item.entry.guards.is_empty()).then(|| quote!(#guarded,));
                let direct = names.local("__dispatch_work");
                quote! {
                let #direct = #turn.direct(self.as_ref(), #book, #index, #boundary);
                    #src_slot
                    let (#requests, #account) = unsafe { #book.parts_mut() };
                    unsafe { <Self as #h2::server::task::raw::Select<'d, #identity, 9>>::#call::<#phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, #schema, _, #route, #guard_t #state, _, _, _, _>(
                        #requests, #account, #key, #head, #guard_a #length,
                        <#route>::MAX_BODY, #boundary,
                        [#phase::#open,#phase::#ready], #guard_k
                        #direct, #limits, #conn, #turn.owner, #app_v, #storage,
                        #turn.mode, #turn.report,
                    ) }
                }
            }
            serve::Mode::Fiber {
                task,
                fiber: producer,
            } => {
                let task = serve::Task::new(item, task);
                let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
                let total = context
                    .exec
                    .queued()
                    .filter(|task| task.capacity().is_some())
                    .count();
                let index_v = context.exec.queued_quota(task).map_or(0, |index| index);
                let maker = syn::Index::from(producer.slot);
                let [f_ids, f_tasks, f_quotas, f_makers, f_timer] =
                    ["ids", "tasks", "quotas", "task_producers", "timer"].map(local);
                let quota = usize::from(producer.quota.is_some());
                let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
                    quote!(#this.#f_quotas)
                } else {
                    quote!(&mut [])
                };
                let open = format_ident!("{}Open", item.prepared);
                let finished = format_ident!("{}Build", item.prepared);
                let status = format_ident!("Status");
                let (call, guard_t, guard_a, guard_k) = match guard {
                    Some(guard) => (
                        quote!(guarded),
                        quote!(#guard,),
                        quote!(&#method,),
                        quote!(#guarded,),
                    ),
                    None => (
                        quote!(start),
                        TokenStream::new(),
                        TokenStream::new(),
                        TokenStream::new(),
                    ),
                };
                quote! {
                    let #this = self.as_mut().project();
                    let (#requests, #account) = unsafe { #book.parts_mut() };
                    let #storage = #h2::server::task::raw::Streams {
                        scope: #this.#f_tasks.scope(), table: #tasks, index: #index,
                        quota: #quotas, connection: #turn.owner, key: #key,
                        parent: #turn.wake.into(), tag: #case::Value,
                    };
                    unsafe { #turn.#call::<Self::Incoming, #schema, _, #guard_t #phase, _, #case, _, #state, _, _, #total, #index_v, #quota>(
                        #requests, #account, #key, #head, #guard_a #length,
                        <#route>::MAX_BODY, #boundary, #this.#f_ids,
                        [#phase::#open, #phase::#finished, #phase::#status], #guard_k
                        #conn, #storage, &#this.#f_makers.#maker, #this.#f_state, #this.#f_timer, #limits,
                    ) }
                }
            }
            serve::Mode::Duplex { .. } => {
                let open = format_ident!("{}Open", item.prepared);
                let finished = format_ident!("{}Closed", item.prepared);
                match guard {
                    Some(guard) => quote! {
                        let #this = *self.as_ref().project_ref().#f_state;
                        let (#requests, #account) = unsafe { #book.parts_mut() };
                        unsafe { #h2::server::response::opening::raw::Duplex::<'d, #phase, _, #h2::conn::event::Buf<'d>>::guarded::<Self::Incoming, #guard, #state, _, _, _, _>(
                            #requests, #account, #key, #head, &#method, #length, #boundary,
                            [#phase::#open, #phase::#finished], #guarded, #this, #conn,
                            #turn.owner, #limits, #turn.mode, #turn.report,
                        ) }
                    },
                    None => quote! {
                        let (#requests, _) = unsafe { #book.parts_mut() };
                        unsafe { #h2::server::response::opening::raw::Duplex::<'d,#phase,_,#h2::conn::event::Buf<'d>>::start::<Self::Incoming,_,_,_>(
                            #requests, #key, #head, #length, #boundary,
                            [#phase::#open, #phase::#finished], #conn, #turn.owner, #limits, #turn.mode,
                        ) }
                    },
                }
            }
        };
        leaves.push(execute);
    }
    let reject = quote! {
        #book.reject_head::<#identity,Self,_,_,_>(
            self,#conn,#tasks,#index,#turn.owner,#key,#boundary,
            #code,#phase::Status,#limits,#turn.mode,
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
    let turn = names.local("__turn");
    let core = &paths.core;
    let h2 = &paths.h2;
    let identity = names.ident("__ID");
    let storage = names.local("__storage");
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let build_t = format_ident!("{}H2IncomingBuild", spec.name);
    let (def, _) = task_input(paths, context)?;
    let [input, build, ledger, this] = names.locals(["__input", "__build", "__ledger", "this"]);
    let [row, value] = names.locals(["__selected_row", "__selected_value"]);
    let [conn, registry, index] = names.locals(["__connection", "__registry", "__index"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(local);
    let total = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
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
        let quota_i = context.exec.queued_quota(task).map_or(0, |index| index);
        let quota_n = usize::from(producer.quota.is_some());
        let maker = syn::Index::from(producer.slot);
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
        let quotas = if total == 0 {
            quote!(&mut [])
        } else {
            quote!(#this.#f_quotas)
        };
        arms.extend(quote!{
            #build_t::#open=>{
                #open_i
                let #this=self.as_mut().project();
                let #storage = #h2::server::task::raw::Streams {
                        scope: #this.#f_tasks.scope(), table: #registry, index: #index,
                        quota: #quotas, connection: #turn.owner, key: #row.key(),
                        parent: #turn.wake.into(), tag: #case::Value,
                    };
                unsafe{<Self as #h2::server::task::raw::Worker<'d,#identity>>::open::<_,#schema,#codec,#phase,_,_,_,#case,true>(
                    #row,#value,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#conn,#storage,#turn.mode)};
                #core::manifold::schedule::ControlTurn::idle()
            }
            #build_t::#finished=>{
                #done_i
                let #this=self.as_mut().project();
                let #storage = #h2::server::task::raw::Streams {
                        scope: #this.#f_tasks.scope(), table: #registry, index: #index,
                        quota: #quotas, connection: #turn.owner, key: #row.key(),
                        parent: #turn.wake.into(), tag: #case::Value,
                    };
                unsafe{#storage.finished::<Self::Incoming,#schema,#codec,#phase,_,_,_,_,_,_,#quota_i,#quota_n,true>(
                    #row,#value,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#conn,
                    &#this.#f_makers.#maker,#this.#f_state,#this.#f_timer,#turn.mode)}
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
    let turn = names.local("__turn");
    let core = &paths.core;
    let identity = names.ident("__ID");
    let storage = names.local("__storage");
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let guard_ty = format_ident!("{}H2IncomingGuarded", spec.name);
    let [input, guarded, ledger, this] = names.locals(["__input", "__guarded", "__ledger", "this"]);
    let [conn, registry, index, limits] =
        names.locals(["__connection", "__registry", "__index", "__limits"]);
    let [f_state, f_ids, f_tasks, f_quotas, f_makers, f_timer] =
        ["state", "ids", "tasks", "quotas", "task_producers", "timer"].map(local);
    let total = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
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
                        let quota_i = context.exec.queued_quota(task).map_or(0, |index| index);
                        let quota = usize::from(producer.quota.is_some());
                        let maker = syn::Index::from(producer.slot);
                        let quotas = if total == 0 {
                            quote!(&mut [])
                        } else {
                            quote!(#this.#f_quotas)
                        };
                        quote! {
                                let #this=self.as_mut().project();
                                let #storage = #h2::server::task::raw::Streams {
                            scope: #this.#f_tasks.scope(), table: #registry, index: #index,
                            quota: #quotas, connection: #turn.owner, key: #input.key(),
                            parent: #turn.wake.into(), tag: #case::Value,
                        };
                                unsafe{<Self as #h2::server::task::raw::Worker<'d,#identity>>::guard_end::<#schema,#owner_c,#guard,#phase,_,_,#case,_,#state,_,_,_,_,#total,#quota_i,#quota>(
                                    #input,&#method,#this.#f_ids,#phase::#receive,#phase::Status,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,
                                    #conn,#storage,&#this.#f_makers.#maker,#this.#f_state,#this.#f_timer,#limits,#turn)}
                            }
                    } else {
                        quote! {
                            let #this=self.as_ref().project_ref();
                            (unsafe{<Self as #h2::server::task::raw::Worker<'d,#identity>>::guard_open::<#schema,#owner_c,#guard,#state,#phase,_,_,_,_>(
                                #input,&#method,#this.#f_state,&#this.#f_ids,#phase::#receive,#phase::Status,#ledger,
                                #conn,#limits,#turn)},#core::manifold::schedule::ControlTurn::idle())
                        }
                    }
                }
                serve::Mode::Sync | serve::Mode::Stream { .. } => {
                    let next =
                        format_ident!("{}{}", item.prepared, if done { "Ready" } else { "Open" });
                    let call = if done {
                        quote! {unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::guard_end::<#schema, #codec, #guard, #state, #phase, _, _, _, _, _>(
                        #input,&#method,#phase::#next,#this,#ledger,#conn,#turn.owner,#limits,#turn.mode,#turn.report)}}
                    } else {
                        quote! {(unsafe{<#core::body::flow::raw::Receiver<'d, #codec, ::core::convert::Infallible, ::core::convert::Infallible> as #h2::server::response::guard::raw::Guarded>::guard_open::<Self::Incoming, #schema, #guard, #state, #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, _, _, _, _, _, _, 9, true, false>(
                        #input,&#method,#phase::#next,#this,#ledger,#conn,#turn.owner,#limits,#turn.mode,#turn.report)},
                        #core::manifold::schedule::ControlTurn::idle())}
                    };
                    quote! {let #this=*self.as_ref().project_ref().#f_state;#call}
                }
                serve::Mode::Duplex { .. } => {
                    let next =
                        format_ident!("{}{}", item.prepared, if done { "Closed" } else { "Open" });
                    quote! {let #this=*self.as_ref().project_ref().#f_state;
                    (unsafe{<#h2::conn::event::Buf<'d> as #h2::server::response::guard::raw::Guarded>::check_duplex::<Self::Incoming, #schema, #guard, #state, #phase, _, _, _, _, _>(
                        #input,&#method,#this,#phase::#next,#ledger,#conn,#turn.owner,#limits,#turn.mode,#turn.report)},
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
