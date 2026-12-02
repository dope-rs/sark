use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{app::serve, runtime::paths::Paths};

pub(super) struct Flat {
    pub(super) definition: TokenStream,
    pub(super) ty: TokenStream,
    pub(super) parameters: TokenStream,
    pub(super) generic: TokenStream,
    pub(super) inferred: TokenStream,
    pub(super) name: syn::Ident,
}

pub(super) fn name(spec: &crate::app::spec::Spec, queued: bool) -> syn::Ident {
    format_ident!(
        "__{}{}",
        spec.name,
        if queued { "Queued" } else { "Direct" }
    )
}

pub(super) fn destination(spec: &crate::app::spec::Spec) -> syn::Ident {
    format_ident!("__{}Destination", spec.name)
}

pub(super) fn body_layout(name: &syn::Ident) -> syn::Ident {
    format_ident!("{}Body", name)
}

pub(super) fn resumable(name: &syn::Ident) -> syn::Ident {
    format_ident!("{}Resumable", name)
}

pub(super) fn completed(name: &syn::Ident) -> syn::Ident {
    format_ident!("{}Completed", name)
}

pub(super) fn tag(name: &syn::Ident, variant: &syn::Ident) -> syn::Ident {
    format_ident!(
        "{}_{}_TAG",
        name.to_string().to_uppercase(),
        variant.to_string().to_uppercase()
    )
}

pub(super) fn case(name: &syn::Ident, variant: &syn::Ident) -> syn::Ident {
    format_ident!("{}{}Case", name, variant)
}

pub(super) fn end(task: serve::Task<'_, '_>) -> syn::Ident {
    if task.quota().is_some() {
        task.phase("End")
    } else if task.is_stream() {
        format_ident!("EndAsync")
    } else if matches!(task.route.mode, serve::Mode::Stream { .. }) {
        format_ident!("EndSync")
    } else {
        format_ident!("EndFixed")
    }
}

pub(super) fn quota(index: Option<usize>, source: TokenStream) -> (usize, TokenStream) {
    match index {
        None => (0usize, quote!([])),
        Some(index) => {
            let prefix = (0..index).map(|_| quote!(_));
            let value = crate::macros::tokens::local("__quota");
            (
                1usize,
                quote!({
                    let [#(#prefix,)* #value, ..] = &mut *#source;
                    [#value]
                }),
            )
        }
    }
}

pub(super) fn counts(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
    queued: bool,
) -> TokenStream {
    let ns = &paths.fiber;
    let [tasks, quotas, total] = spec.state_generics.locals(["tasks", "quotas", "__total"]);
    let tasks_in_plane = exec.tasks().iter().filter(|task| {
        if queued {
            task.is_queued()
        } else {
            task.route.entry.method != crate::app::route::Method::Head
                || matches!(task.route.mode, serve::Mode::Fiber { .. })
        }
    });
    let capacities: Vec<_> = tasks_in_plane
        .clone()
        .filter_map(|task| task.capacity())
        .collect();
    if capacities.is_empty() {
        return TokenStream::new();
    }
    let values: Vec<_> = (0..capacities.len())
        .map(|index| spec.state_generics.ident(&format!("__quota{index:04}")))
        .collect();
    let bounded = tasks_in_plane.count() == capacities.len();
    let limit = bounded.then(|| {
        quote! {
            let #tasks = #tasks.min(#ns::o3::depot::capacity::Count::new(#total));
        }
    });
    quote! {
        let (#quotas, #total) = const {
            let #quotas = [#(
                #ns::o3::depot::capacity::Limit::<{ u32::MAX as usize }>
                    ::fixed::<{ #capacities }>().count().get(),
            )*];
            let [#(#values),*] = #quotas;
            (#quotas, 0u32 #(.saturating_add(#values))*)
        };
        #limit
    }
}

pub(super) fn direct(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
) -> Flat {
    let ns = &paths.fiber;
    let http = &paths.http;
    let h1 = &paths.h1;
    let flat = name(spec, false);
    let projection = format_ident!("{}Projection", flat);
    let lifetime = (!exec.fibers().is_empty()).then(|| quote!('d,));
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut variants = Vec::new();
    let mut ends = Vec::new();
    for task in exec.tasks().iter().copied() {
        match &task.route.mode {
            serve::Mode::Fiber { fiber, .. } => {
                let future = task.phase("Future");
                let head = task.phase("Head");
                let f = task.phase("F");
                let o = task.phase("O");
                let actual = &fiber.future;
                let output =
                    quote!(<#actual as #ns::dope::core::executor::task::Fiber<'d>>::Output);
                params.push(quote!(#f));
                params.push(quote!(#o));
                args.push(quote!(#actual));
                args.push(output);
                variants.push(quote! {
                    #future {
                        #[pin]
                        future: #f,
                        id: #http::request::Id<'d>,
                        response: #h1::wire::response::Context,
                    },
                    #head {
                        completed: #o,
                        id: #http::request::Id<'d>,
                        response: #h1::wire::response::Context,
                    },
                });
                if !fiber.stream || task.route.entry.method == crate::app::route::Method::Head {
                    continue;
                }
                let route = task.route();
                let state = spec.state.ty();
                let core = &paths.core;
                args.push(quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>));
            }
            serve::Mode::Stream { .. } => {
                if task.route.entry.method == crate::app::route::Method::Head {
                    continue;
                }
                let core = &paths.core;
                let route = task.route();
                let state = spec.state.ty();
                args.push(quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>));
            }
            serve::Mode::Sync | serve::Mode::Duplex { .. } => continue,
        }
        let body = task.phase("Body");
        let s = task.phase("S");
        let end = end(task);
        params.push(quote!(#s));
        variants.push(quote! {
            #body {
                #[pin]
                stream: #s,
            },
        });
        if !ends.contains(&end) {
            variants.push(quote! {
                #end {},
            });
            ends.push(end);
        }
    }
    if variants.is_empty() {
        return Flat {
            definition: TokenStream::new(),
            ty: quote!(()),
            parameters: TokenStream::new(),
            generic: quote!(()),
            inferred: TokenStream::new(),
            name: flat,
        };
    }
    Flat {
        definition: quote! {
            #[#ns::pin_project::pin_project(project = #projection)]
            enum #flat<#lifetime #(#params),*> {
                #(#variants)*
            }
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        parameters: quote!(#(#params),*),
        generic: quote!(#flat<#lifetime #(#params),*>),
        inferred: TokenStream::new(),
        name: flat,
    }
}

pub(super) fn queued(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
    h2: bool,
) -> Flat {
    let ns = &paths.fiber;
    let http = &paths.http;
    let core = &paths.core;
    let flat = if h2 {
        name(spec, true)
    } else {
        format_ident!("__{}Quic", spec.name)
    };
    let enabled = if h2 {
        paths.h2().is_some()
    } else {
        paths.h3().is_some()
    };
    let projection = format_ident!("{}Projection", flat);
    let lifetime = (!exec.fibers().is_empty()).then(|| quote!('d,));
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut variants = Vec::new();
    let mut has_body = false;
    let mut resume_variants = TokenStream::new();
    let mut resume_arms = TokenStream::new();
    let resume_type = resumable(&flat);
    let resume_entry = spec.state_generics.local("__resume_entry");
    let mut completed_variants = TokenStream::new();
    let mut tags = Vec::new();
    let mut cases = Vec::new();
    let mut ordinal = 0usize;
    for task in exec.queued().filter(|_| enabled) {
        let route_quota = exec.queued_quota(task);
        match &task.route.mode {
            serve::Mode::Fiber { fiber, .. } => {
                let future = task.phase("Future");
                let f = task.phase("F");
                let actual = &fiber.future;
                params.push(f.clone());
                args.push(quote!(#actual));
                variants.push(quote! {
                    #future {
                        #[pin] future: #f,
                        id: #http::request::Id<'d>,
                    },
                });
                let selected = case(&flat, &future);
                cases.push((
                    selected.clone(),
                    ordinal,
                    quote!(#core::manifold::task::Future<'d, #selected, #f>),
                    future.clone(),
                    route_quota,
                ));
                ordinal += 1;
                if h2 && fiber.stream {
                    let head = task.phase("Head");
                    let head_tag = tag(&flat, &head);
                    tags.push((
                        head_tag.clone(),
                        proc_macro2::Literal::usize_unsuffixed(ordinal),
                    ));
                    let output = task.phase("O");
                    params.push(output.clone());
                    args.push(quote!(
                        <#actual as #ns::dope::core::executor::task::Fiber<'d>>::Output
                    ));
                    variants.push(quote! {
                        #head { completed: #output, id: #http::request::Id<'d> },
                    });
                    completed_variants.extend(quote!(#head = #head_tag,));
                    let selected = case(&flat, &head);
                    cases.push((
                        selected.clone(),
                        ordinal,
                        quote!(#core::manifold::task::Head<'d, #selected, #output>),
                        head.clone(),
                        route_quota,
                    ));
                    ordinal += 1;
                }
                if !fiber.stream {
                    continue;
                }
            }
            serve::Mode::Stream { .. } => {}
            serve::Mode::Sync | serve::Mode::Duplex { .. } => continue,
        }
        if task.route.entry.method != crate::app::route::Method::Head {
            let body = task.phase("Body");
            let s = task.phase("S");
            let route = task.route();
            let state = spec.state.ty();
            params.push(s.clone());
            args.push(quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>));
            has_body = true;
            let body_tag = tag(&flat, &body);
            tags.push((
                body_tag.clone(),
                proc_macro2::Literal::usize_unsuffixed(ordinal),
            ));
            let selected = case(&flat, &body);
            cases.push((
                selected.clone(),
                ordinal,
                quote!(#core::manifold::task::Body<#selected, #s>),
                body.clone(),
                route_quota,
            ));
            ordinal += 1;
            variants.push(quote! {
                #body { held: bool, #[pin] stream: #s },
            });
            if h2 {
                resume_variants.extend(quote!(#body = #body_tag,));
                let native = &paths.h2;
                resume_arms.extend(quote! {
                    #resume_type::#body => unsafe {
                        #native::server::task::resume_body(#resume_entry.project::<#selected>())
                    },
                });
            }
        }
    }
    if variants.is_empty() {
        return Flat {
            definition: TokenStream::new(),
            ty: quote!(()),
            parameters: TokenStream::new(),
            generic: quote!(()),
            inferred: TokenStream::new(),
            name: flat,
        };
    }
    let repr = if u8::try_from(ordinal - 1).is_ok() {
        quote!(u8)
    } else if u16::try_from(ordinal - 1).is_ok() {
        quote!(u16)
    } else if u32::try_from(ordinal - 1).is_ok() {
        quote!(u32)
    } else {
        quote!(usize)
    };
    let resumable = (h2 && has_body).then(|| {
        let name = resumable(&flat);
        quote! {
            #[repr(#repr)]
            enum #name { #resume_variants }
        }
    });
    let completed = (!completed_variants.is_empty()).then(|| {
        let name = completed(&flat);
        quote! {
            #[repr(#repr)]
            enum #name { #completed_variants }
        }
    });
    let layout = body_layout(&flat);
    let fields = (has_body && !h2).then(|| {
        quote! {
            #[repr(C)]
            struct #layout<S> {
                tag: #repr,
                held: ::core::mem::MaybeUninit<bool>,
                stream: ::core::mem::MaybeUninit<S>,
            }
        }
    });
    let placements = exec.fibers().iter().filter(|_| enabled).map(|(task, _)| {
        let slot = task.slot();
        let future = task.phase("F");
        let selected = case(&flat, &task.phase("Future"));
        let (count, selected_quota) = quota(exec.queued_quota(*task), quote!(__quotas));
        quote! {
            impl<'d, #(#params),*> #core::manifold::task::Place<'d, #slot, #count>
                for #flat<#lifetime #(#params),*>
            {
                type Future = #future;
                type Tag = #selected;
                const TAG: Self::Tag = #selected::Value;
                fn quota(__quotas: &mut Self::Quotas) -> [&mut u32; #count] { #selected_quota }
            }
        }
    });
    let quota_count = exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let quota_type = if quota_count == 0 && !h2 {
        quote!(())
    } else {
        quote!([u32; #quota_count])
    };
    let [entry, quotas, value] = spec
        .state_generics
        .locals(["__entry", "__quotas", "__value"]);
    let [target, source] = spec.state_generics.idents(["__Target", "__Source"]);
    let slot = spec.state_generics.lifetime("slot");
    let cancellation = cases
        .iter()
        .map(|(case, _, _, variant, index)| {
            let (_, quota) = quota(*index, quote!(#quotas));
            quote! {
                #projection::#variant { .. } => unsafe {
                    #core::manifold::task::cancel(#entry.project::<#case>(), #quota)
                },
            }
        })
        .collect::<Vec<_>>();
    let storage = quote! {
        impl<'d, #(#params),*> #core::manifold::task::Storage<'d>
            for #flat<#lifetime #(#params),*>
        {
            type Quotas = #quota_type;
            fn cancel<#slot, #target: ::core::marker::Copy, #source: #slot>(
                mut #entry: #ns::dope::core::executor::task::storage::fixed::schedule::Entry<
                    #slot, 'd, Self, #target, #source,
                >,
                #quotas: &mut Self::Quotas,
            ) -> #target {
                let #value = #entry.value();
                match #value.project() { #(#cancellation)* }
            }
        }
    };
    let resumption = h2.then(|| {
        let native = &paths.h2;
        let symbols = &spec.state_generics;
        let id = symbols.ident("__ResumeID");
        let [value, phase] = symbols.locals(["__resume_value", "__resume_phase"]);
        let selected = if has_body {
            quote!(#resume_type)
        } else {
            quote!(::core::convert::Infallible)
        };
        quote! {
            unsafe impl<'d, #(#params,)* #id: #ns::dope::core::driver::route::Identity + 'd>
                #native::server::task::BodyResume<'d, #id>
                for #flat<#lifetime #(#params),*>
            {
                unsafe fn resume(
                    mut #resume_entry: #ns::dope::core::executor::task::storage::fixed::schedule::Entry<
                        '_, 'd, Self, #native::server::Target<'d, #id>,
                        #native::server::Target<'d, #id>,
                    >,
                ) {
                    let #phase = {
                        let #value = #resume_entry.value();
                        ::core::ptr::NonNull::from(unsafe { #value.get_unchecked_mut() })
                            .cast::<#selected>()
                    };
                    match *unsafe { #phase.as_ref() } { #resume_arms }
                }
            }
        }
    });
    let consumers = exec.fibers().iter().filter(|(_, kind)| enabled && h2 && kind.stream).map(|(task, _)| {
        let native = &paths.h2;
        let symbols = &spec.state_generics;
        let head = case(&flat, &task.phase("Head"));
        let output = task.phase("O");
        let [route, response] = symbols.idents(["__HeadRoute", "__HeadValue"]);
        let parameters = params.iter().filter(|param| **param != output);
        let arguments = params.iter().map(|param| {
            if *param == output { quote!(#response) }
            else { quote!(#param) }
        });
        let actual = quote!(#flat<#lifetime #(#arguments),*>);
        let (count, _) = quota(exec.queued_quota(*task), TokenStream::new());
        let [slot_life, registry_life, row] = symbols.lives(["__head_slot", "__head_registry", "__head_row"]);
        let [id, fields, incoming, queue, task_id, mode, report, live] = symbols.idents([
            "__HeadID", "__HeadFields", "__HeadIncoming", "__HeadQueue",
            "__HeadTask", "__HeadMode", "__HeadReport", "__HEAD_LIVE",
        ]);
        let [queued, registered, input, quota, connection, owner, state, reporter] = symbols.locals([
            "__head_queued", "__head_registered", "__head_input", "__head_quota", "__head_connection",
            "__head_owner", "__head_mode", "__head_report",
        ]);
        let request_id = symbols.local("__head_id");
        let completed = symbols.local("__head_completed");
        let schedule = quote!(#ns::dope::core::executor::task::storage::fixed::schedule);
        let target = quote!(#native::server::Target<'d, #id>);
        let identity = quote!(#ns::dope::manifold::network::listener::conn::Id<'d, #id>);
        let (stream, consume) = if task.route.entry.method == crate::app::route::Method::Head {
            let destination = destination(spec);
            let slot = task.slot();
            (TokenStream::new(), quote!(#native::server::task::consume_complete::<
                #id, #fields, #actual, #incoming, #queue, #destination<(), #slot>,
                #route, #response, #mode, #report, #task_id, #count, #live,
            >(#queued, #request_id, #completed, #registered, #input, #destination::<(), #slot> { storage: () },
                #quota, #connection, #owner, #state, #reporter)))
        } else {
            let body = case(&flat, &task.phase("Body"));
            let stream = task.phase("S");
            (quote!(, Stream = #stream), quote!(#native::server::task::consume_stream::<
                #id, #fields, #actual, #incoming, #queue, #body,
                #route, #response, #mode, #report, #task_id, #count, #live,
            >(#queued, #request_id, #completed, #registered, #input, #body::Value,
                #quota, #connection, #owner, #state, #reporter)))
        };
        quote! {
            impl<'d, #(#parameters,)* #route, #response>
                #native::server::task::ConsumeHead<'d, #actual, #route, #count> for #head
            where
                #response: #http::payload::response::dispatch::Response<
                    'd, 'd, #route, ::core::convert::Infallible #stream,
                >,
            {
                type Completed = #response;

                unsafe fn consume<#slot_life, #registry_life, #row, #id, #fields, #incoming,
                    #queue, #task_id, #mode, #report, const #live: bool>(
                    #queued: #schedule::selected::Vacant<
                        #slot_life, 'd, #actual, #target, #queue,
                    >,
                    #request_id: #http::request::Id<'d>,
                    #completed: Self::Completed,
                    #registered: #native::server::task::TaskEntry<#registry_life, #task_id>,
                    #input: #core::o3::depot::queue::indexed::lanes::entry::raw::Slot<
                        #row, #native::stream::Key, #incoming, 9, #live,
                    >,
                    #quota: [&mut u32; #count],
                    #connection: &mut #native::conn::machine::Connection<
                        'd, #native::ServerRole, #fields, #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    #owner: #identity,
                    #state: &mut #mode,
                    #reporter: &mut #report,
                ) -> #core::manifold::schedule::ControlTurn<#native::conn::DataBlock>
                where
                    'd: #row,
                    #id: #ns::dope::core::driver::route::Identity + 'd,
                    #fields: #http::field::metadata::section::rules::Policy,
                    #incoming: #native::server::task::OutputLayout<'d>,
                    #queue: #schedule::selected::Placement<#slot_life, 'd, Source = #target>,
                    #mode: #native::server::task::Transitions<#identity>,
                    #report: #native::server::app::Response<#identity>,
                { unsafe { #consume } }
            }
        }
    });
    let cases = cases.into_iter().map(|(selected, ordinal, value, _, _)| {
        let ordinal = proc_macro2::Literal::usize_unsuffixed(ordinal);
        quote! {
            #[derive(Clone, Copy)]
            #[repr(#repr)]
            enum #selected { Value = #ordinal }
            unsafe impl<#lifetime #(#params),*>
                #ns::dope::core::executor::task::storage::fixed::schedule::selected::Variant<
                    #flat<#lifetime #(#params),*>,
                > for #selected
            {
                type Value = #value;
            }
        }
    });
    let tags = tags
        .into_iter()
        .map(|(tag, value)| quote!(const #tag: #repr = #value;));
    let inferred = params.iter().map(|_| quote!(_));
    Flat {
        definition: quote! {
            #[#ns::pin_project::pin_project(project = #projection)]
            #[repr(#repr)]
            enum #flat<#lifetime #(#params),*> { #(#variants)* }
            #(#tags)*
            #resumable
            #completed
            #fields
            #storage
            #resumption
            #(#placements)*
            #(#cases)*
            #(#consumers)*
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        parameters: quote!(#(#params),*),
        generic: quote!(#flat<#lifetime #(#params),*>),
        inferred: quote!(#flat<#lifetime #(#inferred),*>),
        name: flat,
    }
}
