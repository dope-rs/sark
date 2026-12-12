use crate::{
    app::{
        inputs,
        serve::{
            Fiber, Mode, RouteSpec,
            flat::Flat,
            handle::{
                Context,
                h1::{
                    app::chunk::headers::{head_entries, response_storage},
                    plan::H1Plan,
                },
                head::target,
                task::body::Stage,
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
    let [root, selected, progress, input, turn, body, ingress, frame] = names.idents([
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
        let mut #selected = #http::o3::mem::slot::raw::Adopt::occupied(#root.cast::<#layout>());
        let #progress = {
            let #h1::session::raw::Input {
                request: #core::decode::raw::Buffered { body: #body, .. },
                ingress: #ingress, #fields ..
            } = #selected.get_mut();
            #receive
        };
    }
}

fn buffered_inputs(
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    direct: &Flat,
    index: usize,
    item: &RouteSpec<'_, Mode<'_>>,
    task: Option<Task<'_, '_>>,
) -> TokenStream {
    let paths = context.paths;
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let root = names.ident("__request_state");
    let state = &plan.state.name;
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let env = names.lifetime("env");
    let head = quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    let [input, turn, life, native, this, selected, progress] = names.idents([
        "input",
        "turn",
        "lifecycle",
        "native",
        "this",
        "__selected_input",
        "__progress",
    ]);
    let f_state = tokens::local("state");
    let (_, _, proof) = plan.state.input_tags(index, item.is_bodyless());
    let (planargs, storage, output) = if let Mode::Duplex { family } = &item.mode {
        let family = family.index();
        (
            quote!(true, 0, #family, true),
            TokenStream::new(),
            quote!(#h1::session::raw::Resources { app: *#this.#f_state, gzip: (), stream: (), quota: [] }),
        )
    } else {
        let (polled, reserve, quota, storage, gzip) = response_storage(context, direct, item, task);
        (
            quote!(#polled, _, 0, false),
            storage,
            quote!(#h1::session::raw::Resources { app: *#this.#f_state, gzip: #gzip, stream: #reserve, quota: #quota }),
        )
    };
    let mutable = (!storage.is_empty()).then(|| quote!(mut));
    let call = quote!(#head::respond::<#planargs, _, _, _, _, _, _>(
        #selected, #progress, #input, #h1::session::raw::RequestScope::new(#root, #turn, #life), #output, #native));
    let arms = [true, false]
        .into_iter()
        .filter(|fixed| !fixed || !item.is_bodyless())
        .map(|fixed| {
            let row = &plan.state.inputs[index];
            let layout = &row.open[usize::from(fixed)];
            let select = resume_selection(
                paths,
                names,
                layout,
                &row.codec,
                fixed,
                quote!(#head::LIMIT.chunked()),
            );
            let phase = if fixed { "Fixed" } else { "Chunked" };
            let variant = format_ident!("Input{phase}{index:04}");
            quote! {
                #state::#variant { .. } => {
                    #proof
                    let #mutable #this = self.as_mut().project();
                    #storage
                    unsafe { #select #call }
                },
            }
        });
    quote!(#(#arms)*)
}

fn task_work(
    paths: &Paths,
    plan: &H1Plan<'_, '_>,
    variant: &syn::Ident,
    next_tag: &syn::Ident,
    layout: &TokenStream,
) -> TokenStream {
    let names = &plan.source.spec.state_generics;
    let state = &plan.state.name;
    let tag = &plan.state.tag;
    let root = names.ident("__request_state");
    let h1 = &paths.h1;
    let [input, turn, life, native] = names.idents(["input", "turn", "lifecycle", "native"]);
    quote! {
        #state::#variant { .. } => unsafe {
            <#layout>::work::<Self, _, _>(#input, #h1::session::raw::RequestScope::new(#root, #turn, #life), 0 as #tag, #next_tag, #native)
        },
    }
}

fn task_finish(
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    index: usize,
    buffered: bool,
) -> TokenStream {
    let paths = context.paths;
    let names = &context.plan.spec.state_generics;
    let env = names.lifetime("env");
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let root = names.ident("__request_state");
    let h1 = &paths.h1;
    let state = &plan.state.name;
    let variant = if buffered {
        format_ident!("FinishBuffered{index:04}")
    } else {
        format_ident!("Finish{index:04}")
    };
    let [input, turn, life, native] = names.idents(["input", "turn", "lifecycle", "native"]);
    let state_ty = &plan.state.ty;
    quote! {
        #state::#variant { .. } => {
            unsafe {
                const { <#state_ty>::__INPUT_LAYOUT };
                <Self as #h1::session::raw::Task<#env, 'd, #identity, #wire, #mode, #index>>::finish::<#buffered>(
                    self.as_mut(), #input, #h1::session::raw::RequestScope::new(#root, #turn, #life), #native,
                )
            }
        }
    }
}

fn task_input(
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    index: usize,
    fiber: &Fiber<'_>,
    fixed: bool,
) -> TokenStream {
    let paths = context.paths;
    let names = &context.plan.spec.state_generics;
    let env = names.lifetime("env");
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let root = names.ident("__request_state");
    let h1 = &paths.h1;
    let state = &plan.state.name;
    let tag = &plan.state.tag;
    let state_ty = &plan.state.ty;
    let phase = if fixed { "Fixed" } else { "Chunked" };
    let variant = format_ident!("Input{phase}{index:04}");
    let discard = matches!(fiber.body, inputs::Body::Discarded);
    let build = matches!(fiber.body, inputs::Body::Json);
    let finished = matches!(fiber.body, inputs::Body::Json | inputs::Body::Contiguous);
    let row = &plan.state.inputs[index];
    let layout = &row.open[usize::from(fixed)];
    let terminal = &row.finish;
    let [input, turn, life, native] = names.idents(["input", "turn", "lifecycle", "native"]);
    let method = if discard {
        format_ident!("discard")
    } else {
        format_ident!("resume")
    };
    let select = resume_selection(
        paths,
        names,
        layout,
        &row.codec,
        fixed,
        quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::LIMIT.chunked()),
    );
    let [selected, progress] = names.idents(["__selected_input", "__progress"]);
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
            unsafe {
                #select
                #selected.into_uninit();
                <Self as #h1::session::raw::Task<#env, 'd, #identity, #wire, #mode, #index>>::#method::<
                    #build_a #extent, #frame, _,
                >(
                    self.as_mut(), #progress, #input, #h1::session::raw::RequestScope::new(#root, #turn, #life),
                    #work #finished #native,
                )
            }
        }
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
    let tag = &plan.state.tag;
    let path = format_ident!("{}HeadPath", context.plan.spec.name);
    let h1 = &paths.h1;
    let [params, captures] = names.idents(["params", "captures"]);
    let [stage, fields] = names.idents(["__head_stage", "__query_fields"]);
    let choice = format_ident!("{}HeadRoute", context.plan.spec.name);
    let http = &paths.http;
    let [input, line, key, target, end] = names.idents([
        "input",
        "line",
        "__line_method",
        "__line_target",
        "__line_end",
    ]);
    let mut fresh = TokenStream::new();
    let mut exact = TokenStream::new();
    let mut receive = TokenStream::new();
    for (index, item) in plan.heads() {
        let variant = &item.prepared;
        let request = &item.schema;
        let take = if target::is_scalar(item.entry) {
            quote! {
                let (#captures, #fields) = match #stage {
                    ::core::ops::ControlFlow::Continue((_, #captures, _)) =>
                        (*#captures, #h1::session::raw::Query::default()),
                    ::core::ops::ControlFlow::Break(query) =>
                        ((), #h1::session::raw::Query::ready(
                            <<#request as #core::route::Schema>::Head as #core::request::raw::Compressed<#request>>::query_fields(query),
                        )),
                };
            }
        } else {
            quote! {
                let (_, #captures, _) = #stage;
                let #captures = *#captures;
                let #fields = #h1::session::raw::Query::default();
            }
        };
        let pattern = quote!(#path::#variant(#stage));
        let params_v = if context.plan.spec.route_plan.has_params(index) {
            quote!(<<#request as #core::route::Schema>::RawParams
                as #core::route::Params>::from_match(#captures))
        } else {
            quote!(())
        };
        let fresh_e = head_entries(paths, context, index, item, request);
        if !context.plan.spec.route_plan.has_params(index) {
            let (open, reader, close) = if target::is_scalar(item.entry) {
                let query = item.entry.request.query;
                (
                    quote!(let mut #fields = #h1::session::raw::Eager::<#request, #query>(
                        #h1::session::raw::Query::default(),
                    );),
                    quote!(::core::option::Option::Some(&mut #fields)),
                    quote!(let #fields = #fields.0;),
                )
            } else {
                (
                    TokenStream::new(),
                    quote!(::core::option::Option::<&mut ::core::convert::Infallible>::None),
                    quote!(let #fields = #h1::session::raw::Query::default();),
                )
            };
            exact.extend(quote! {
                #choice::#variant { path_end, .. } => {
                    let #end = *path_end;
                    if #target.get(#end) == ::core::option::Option::Some(&b' ') {
                        if let ::core::option::Option::Some(#line) =
                            #http::h1::head::line::Request::matched(&mut *#input, #key, #end)
                        {
                            let #params = ();
                            let #fields = #h1::session::raw::Query::default();
                            #fresh_e
                        }
                    } else {
                        #open
                        if let ::core::option::Option::Some(#line) =
                            #http::h1::head::line::Request::queried(&mut *#input, #key, #end, #reader)
                        {
                            #close
                            let #params = ();
                            #fresh_e
                        }
                    }
                }
            });
        }
        fresh.extend(quote!(#pattern => { #take let #params = #params_v; #fresh_e },));
        if item.entry.mode.is_upgrade() {
            continue;
        }
        match &item.mode {
            Mode::Sync | Mode::Duplex { .. } => {
                receive.extend(buffered_inputs(context, plan, direct, index, item, None));
            }
            Mode::Stream { task } => {
                receive.extend(buffered_inputs(
                    context,
                    plan,
                    direct,
                    index,
                    item,
                    Some(Task::new(item, task)),
                ));
            }
            Mode::Fiber { fiber, .. } => {
                for (phase, stage, fixed) in Stage::h1(&item.mode, item.is_bodyless()) {
                    if stage.is_h1_done() {
                        receive.extend(task_finish(
                            context,
                            plan,
                            index,
                            stage == Stage::BufferedFinish,
                        ));
                    } else if phase == "WorkFixed" || phase == "WorkChunked" {
                        let variant = format_ident!("{phase}{index:04}");
                        let phase_in = if fixed { "InputFixed" } else { "InputChunked" };
                        let next_tag = format_ident!("{tag}{phase_in}{index:04}");
                        receive.extend(task_work(
                            paths,
                            plan,
                            &variant,
                            &next_tag,
                            &plan.state.inputs[index].open[usize::from(fixed)],
                        ));
                    } else {
                        receive.extend(task_input(context, plan, index, fiber, fixed));
                    }
                }
            }
        }
    }
    [fresh, exact, receive]
}
