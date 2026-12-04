use crate::{
    app::{
        inputs,
        serve::{
            Fiber, Mode, RouteSpec,
            flat::{self, Flat},
            handle::{
                Context,
                h1::{
                    app::chunk::headers::{head_entries, response_storage},
                    plan::{self, H1Plan},
                    route,
                },
                head,
                task::body::{Phase, Stage},
            },
            task::Task,
        },
    },
    macros::tokens,
    runtime::paths::Paths,
    types::Generics,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

fn resume_selection(
    paths: &Paths,
    names: &Generics,
    layout: &TokenStream,
    codec: &TokenStream,
    fixed: bool,
    limits: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let core = &paths.core;
    let [root, selected, progress, input, turn, body, ingress, frame] = names.locals([
        "__request_state",
        "__selected_input",
        "__progress",
        "input",
        "turn",
        "__body",
        "__ingress",
        "__frame",
    ]);
    let fields = fixed.then(|| quote!(frame: #frame,));
    let receive = if fixed {
        quote!(#frame.resume::<#codec>(
            #input.as_ref(), #body.declared(), &mut #body.scan, #ingress, &mut #turn.receive.ranges,
        ))
    } else {
        quote!(#turn.receive.chunked.resume::<#codec>(
            #input.as_ref(), #limits, &mut #body.scan, #ingress, &mut #turn.receive.ranges,
        ))
    };
    quote! {
        let mut #selected = #http::o3::mem::slot::raw::Vacant::new(
            &mut *#root.cast::<::core::mem::MaybeUninit<#layout>>(),
        ).assume_init();
        let #progress = {
            let #h1::session::raw::Input {
                request: #core::decode::incoming::raw::Buffered { body: #body, .. },
                ingress: #ingress, #fields ..
            } = #selected.get_mut();
            #receive
        };
    }
}

fn buffered_inputs(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    direct: &Flat,
    index: usize,
    item: &RouteSpec<'_, Mode<'_>>,
    request: &TokenStream,
    task: Option<Task<'_, '_>>,
) -> TokenStream {
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let root = names.local("__request_state");
    let state = &plan.state.name;
    let limits = route::chunk_limit(paths, item);
    let tag = &plan.state.tag;
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let [
        input,
        turn,
        life,
        id,
        native,
        clock,
        this,
        selected,
        progress,
    ] = names.locals([
        "input",
        "turn",
        "lifecycle",
        "id",
        "native",
        "clock",
        "this",
        "__selected_input",
        "__progress",
    ]);
    let f_state = tokens::local("state");
    let (_, _, proof) = plan.state.input_tags(index, item.is_bodyless());
    let env = names.lifetime("env");
    let head = quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    let (storage, mutable, call) = if let Mode::Duplex { family } = &item.mode {
        let family = family.index();
        (
            TokenStream::new(),
            TokenStream::new(),
            quote!(#head::respond::<
                true, 0, #family, true, _, _, _, _, _,
            >(#selected, #progress, #input, #root, #turn, #life, #id,
                *#this.#f_state, (), #clock, (), [], 0 as #tag, #native)),
        )
    } else {
        let (polled, reserve, quota, storage, gzip) = response_storage(context, direct, item, task);
        let mutable = (!storage.is_empty()).then(|| quote!(mut));
        (
            storage,
            quote!(#mutable),
            quote!(#head::respond::<
                #polled, _, 0, false, _, _, _, _, _,
            >(#selected, #progress, #input, #root, #turn, #life, #id,
                *#this.#f_state, #gzip, #clock, #reserve, #quota, 0 as #tag, #native)),
        )
    };
    let arms = [true, false]
        .into_iter()
        .filter(|fixed| !fixed || !item.is_bodyless())
        .map(|fixed| {
            let product =
                Stage::Buffered(Phase::Open).h1_product(paths, names, tag, request, None, fixed);
            let codec = product.codec;
            let layout = product.layout;
            let select = resume_selection(paths, names, &layout, &codec, fixed, limits.clone());
            let phase = if fixed { "Fixed" } else { "Chunked" };
            let variant = format_ident!("Input{phase}{index:04}");
            quote! {
                #state::#variant { .. } => {
                    #proof
                    let #mutable #this = self.project();
                    #storage
                    return unsafe { #select #call };
                },
            }
        });
    quote!(#(#arms)*)
}

fn task_work(
    paths: &Paths,
    names: &Generics,
    state: &syn::Ident,
    tag: &syn::Ident,
    variant: &syn::Ident,
    next_tag: &syn::Ident,
    schema: &TokenStream,
    fiber: &Fiber<'_>,
    fixed: bool,
) -> TokenStream {
    let root = names.local("__request_state");
    let http = &paths.http;
    let selected = names.local("__selected_input");
    let layout = Stage::Receiving(Phase::Open)
        .h1_product(paths, names, tag, schema, Some(&fiber.body), fixed)
        .layout;
    let [input, turn, life, native] = names.locals(["input", "turn", "lifecycle", "native"]);
    quote! {
        #state::#variant { .. } => return unsafe {
            let #selected = #http::o3::mem::slot::raw::Vacant::new(
                &mut *#root.cast::<::core::mem::MaybeUninit<#layout>>(),
            ).assume_init();
            <#layout>::work(#selected, #input, #root, #turn, 0 as #tag, #next_tag, #life, #native)
        },
    }
}

fn task_finish(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    index: usize,
    task: Task<'_, '_>,
    fiber: &Fiber<'_>,
    state: &syn::Ident,
    buffered: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let env = names.lifetime("env");
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let root = names.local("__request_state");
    let h1 = &paths.h1;
    let route = task.route();
    let app = context.plan.spec.state.ty();
    let core = &paths.core;
    let schema = quote!(<#route as #core::manifold::Route<#app>>::Request);
    let tag = &plan.state.tag;
    let variant = if buffered {
        format_ident!("FinishBuffered{index:04}")
    } else {
        format_ident!("Finish{index:04}")
    };
    let stage = if buffered {
        Stage::BufferedFinish
    } else {
        Stage::Receiving(Phase::Finished)
    };
    let layout = stage
        .h1_product(paths, names, tag, &schema, Some(&fiber.body), false)
        .layout;
    let [input, turn, life, native, this, tasks] =
        names.locals(["input", "turn", "lifecycle", "native", "this", "tasks"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(tokens::local);
    let (count, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
    let case = flat::case(&flat::name(context.plan.spec, false), &task.phase("Task"));
    let maker = syn::Index::from(fiber.slot);
    let state_ty = &plan.state.ty;
    quote! {
        #state::#variant { .. } => {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().scope();
            unsafe {
                const {
                    assert!(::core::mem::size_of::<#state_ty>() >= ::core::mem::size_of::<#layout>());
                    assert!(::core::mem::align_of::<#state_ty>() >= ::core::mem::align_of::<#layout>());
                }
                <Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::finish_task::<
                    #buffered, #count, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                    _, _, _, _,
                >(
                    #input, #root, #turn, #life, &mut #tasks, #case, #quota,
                    &#this.#f_makers.#maker, *#this.#f_state, &*#this.#f_timer,
                    0 as #tag, #native,
                )
            }
        }
    }
}

fn task_input(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    index: usize,
    task: Task<'_, '_>,
    fiber: &Fiber<'_>,
    state: &syn::Ident,
    fixed: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let env = names.lifetime("env");
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let root = names.local("__request_state");
    let h1 = &paths.h1;
    let app = context.plan.spec.state.ty();
    let request = task.route.entry.schema(paths, app, &env);
    let tag = &plan.state.tag;
    let state_ty = &plan.state.ty;
    let phase = if fixed { "Fixed" } else { "Chunked" };
    let variant = format_ident!("Input{phase}{index:04}");
    let discard = matches!(fiber.body, inputs::Body::Discarded);
    let build = matches!(fiber.body, inputs::Body::Json);
    let finished = matches!(fiber.body, inputs::Body::Json | inputs::Body::Contiguous);
    let product = Stage::Receiving(Phase::Open).h1_product(
        paths,
        names,
        tag,
        &request,
        Some(&fiber.body),
        fixed,
    );
    let layout = product.layout;
    let terminal = Stage::Receiving(Phase::Finished)
        .h1_product(paths, names, tag, &request, Some(&fiber.body), false)
        .layout;
    let [input, turn, life, native, this, pool] =
        names.locals(["input", "turn", "lifecycle", "native", "this", "tasks"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(tokens::local);
    let (count, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
    let case = flat::case(&flat::name(context.plan.spec, false), &task.phase("Task"));
    let maker = syn::Index::from(fiber.slot);
    let method = if discard {
        format_ident!("discard")
    } else {
        format_ident!("resume_task")
    };
    let codec = product.codec;
    let select = resume_selection(
        paths,
        names,
        &layout,
        &codec,
        fixed,
        route::chunk_limit(paths, task.route),
    );
    let [selected, progress] = names.locals(["__selected_input", "__progress"]);
    let extent = if fixed {
        quote!(::core::num::NonZero<usize>)
    } else {
        quote!(usize)
    };
    let frame = if fixed {
        quote!(#h1::wire::raw::Fixed)
    } else {
        quote!(())
    };
    let build_a = (!discard).then(|| quote!(#build,));
    let work = (!discard).then(|| {
        if build {
            let work = format_ident!("{tag}Work{phase}{index:04}");
            quote!(#work,)
        } else {
            quote!(0 as #tag,)
        }
    });
    let finished = (!discard).then(|| {
        if finished {
            let finished = format_ident!("{tag}Finish{index:04}");
            quote!(#finished,)
        } else {
            quote!(0 as #tag,)
        }
    });
    quote! {
        #state::#variant { .. } => {
            const {
                assert!(::core::mem::size_of::<#state_ty>() >= ::core::mem::size_of::<#terminal>());
                assert!(::core::mem::align_of::<#state_ty>() >= ::core::mem::align_of::<#terminal>());
                assert!(::core::mem::offset_of!(#layout, request) == ::core::mem::offset_of!(#terminal, request));
                assert!(::core::mem::offset_of!(#layout, request.body) == ::core::mem::offset_of!(#terminal, request.body));
            }
            let mut #this = self.project();
            let mut #pool = #this.#f_tasks.as_mut().scope();
            unsafe {
                #select
                drop(#selected.into_uninit());
                <Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::#method::<
                    #build_a #count, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                    #extent, #frame, _, _, _, _, _,
                >(
                    #progress, #input, #root, #turn, #life, &mut #pool, #case, #quota,
                    &#this.#f_makers.#maker, *#this.#f_state, &*#this.#f_timer,
                    0 as #tag, #work #finished #native,
                )
            }
        }
    }
}

pub(super) fn arms(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    select: &head::Names,
    direct: &Flat,
) -> [TokenStream; 4] {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let state = &plan.state.name;
    let tag = &plan.state.tag;
    let choice = &select.head_route_ident;
    let app = context.plan.spec.state.ty();
    let env = names.lifetime("env");
    let [params, captures] = names.locals(["params", "captures"]);
    let mut fresh = TokenStream::new();
    let mut retained = TokenStream::new();
    let mut stored = TokenStream::new();
    let mut receive = TokenStream::new();
    for (index, item) in plan.heads() {
        let variant = &item.prepared;
        let pattern = quote!(#choice::#variant { captures: #captures, .. });
        let request = item.entry.schema(paths, app, &env);
        let line_ty = route::line_type(paths, &request, item.entry);
        let params_v = if context.plan.spec.route_plan.has_params(index) {
            quote!(<<#request as #core::route::Schema>::RawParams
                as #core::route::Params>::from_match(#captures))
        } else {
            quote!(())
        };
        let [fresh_e, retain_e, stored_e] =
            head_entries(paths, context, plan, index, item, &request, &line_ty);
        fresh.extend(quote!(#pattern => { let #params = #params_v; #fresh_e },));
        retained.extend(quote!(#pattern => { let #params = #params_v; #retain_e },));
        let head = plan::State::head(index);
        stored.extend(quote!(#state::#head { .. } => { #stored_e },));
        if item.entry.mode.is_upgrade() {
            continue;
        }
        match &item.mode {
            Mode::Sync | Mode::Duplex { .. } => {
                receive.extend(buffered_inputs(
                    paths, context, plan, direct, index, item, &request, None,
                ));
            }
            Mode::Stream { task } => {
                receive.extend(buffered_inputs(
                    paths,
                    context,
                    plan,
                    direct,
                    index,
                    item,
                    &request,
                    Some(Task::new(item, task)),
                ));
            }
            Mode::Fiber { task, fiber } => {
                let task = Task::new(item, task);
                for (phase, stage, fixed) in Stage::h1(&item.mode, item.is_bodyless()) {
                    if matches!(
                        stage,
                        Stage::Receiving(Phase::Finished) | Stage::BufferedFinish
                    ) {
                        receive.extend(task_finish(
                            paths,
                            context,
                            plan,
                            index,
                            task,
                            fiber,
                            state,
                            stage == Stage::BufferedFinish,
                        ));
                    } else if phase == "WorkFixed" || phase == "WorkChunked" {
                        let variant = format_ident!("{phase}{index:04}");
                        let phase_in = if fixed { "InputFixed" } else { "InputChunked" };
                        let next_tag = format_ident!("{tag}{phase_in}{index:04}");
                        receive.extend(task_work(
                            paths, names, state, tag, &variant, &next_tag, &request, fiber, fixed,
                        ));
                    } else {
                        receive.extend(task_input(
                            paths, context, plan, index, task, fiber, state, fixed,
                        ));
                    }
                }
            }
        }
    }
    [fresh, retained, stored, receive]
}
