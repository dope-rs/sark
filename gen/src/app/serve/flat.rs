use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{route::Method, serve, spec::Spec},
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) struct Flat {
    pub(super) definition: TokenStream,
    pub(super) ty: TokenStream,
    pub(super) inferred: TokenStream,
    pub(super) name: syn::Ident,
}

pub(super) fn name(spec: &Spec, queued: bool) -> syn::Ident {
    format_ident!(
        "__{}{}",
        spec.name,
        if queued { "Queued" } else { "Direct" }
    )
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
            let value = local("__quota");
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
    spec: &Spec,
    exec: &serve::Execution<'_, '_>,
    queued: bool,
) -> TokenStream {
    let ns = &paths.fiber;
    let [tasks, quotas, total] = spec.state_generics.locals(["tasks", "quotas", "__total"]);
    let plane = exec.tasks().iter().filter(|task| {
        if queued {
            task.is_queued()
        } else {
            task.route.entry.method != Method::Head
                || matches!(task.route.mode, serve::Mode::Fiber { .. })
        }
    });
    let caps: Vec<_> = plane.clone().filter_map(|task| task.capacity()).collect();
    if caps.is_empty() {
        return TokenStream::new();
    }
    let values: Vec<_> = (0..caps.len())
        .map(|index| spec.state_generics.ident(&format!("__quota{index:04}")))
        .collect();
    let bounded = plane.count() == caps.len();
    let limit = bounded.then(|| {
        quote! {
            let #tasks = #tasks.min(#ns::o3::depot::capacity::Count::new(#total));
        }
    });
    quote! {
        let (#quotas, #total) = const {
            let #quotas = [#(
                #ns::o3::depot::capacity::Limit::<{ u32::MAX as usize }>
                    ::fixed::<{ #caps }>().count().get(),
            )*];
            let [#(#values),*] = #quotas;
            (#quotas, 0u32 #(.saturating_add(#values))*)
        };
        #limit
    }
}

pub(super) fn direct(paths: &Paths, spec: &Spec, exec: &serve::Execution<'_, '_>) -> Flat {
    let ns = &paths.fiber;
    let http = &paths.http;
    let h1 = &paths.h1;
    let core = &paths.core;
    let flat = name(spec, false);
    let project = format_ident!("{}Projection", flat);
    let lifetime = (!exec.fibers().is_empty()).then(|| quote!('d,));
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut variants = Vec::new();
    let mut ends = Vec::new();
    let mut cases = Vec::new();
    let mut impls = Vec::new();
    let mut heads = Vec::new();
    for task in exec.tasks().iter().copied() {
        let case = case(&flat, &task.phase("Task"));
        match &task.route.mode {
            serve::Mode::Fiber { fiber, .. } => {
                let future = task.phase("Future");
                let head = task.phase("Head");
                let f = task.phase("F");
                let o = task.phase("O");
                let actual = &fiber.future;
                let output =
                    quote!(<#actual as #ns::dope::core::executor::task::Fiber<'d>>::Output);
                cases.push(quote! {
                    #[derive(Clone, Copy)]
                    struct #case;
                });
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
                heads.push((
                    case.clone(),
                    f.clone(),
                    future.clone(),
                    o.clone(),
                    head.clone(),
                ));
                if !fiber.stream || task.route.entry.method == Method::Head {
                    continue;
                }
                let route = task.route();
                let state = spec.state.ty();
                let core = &paths.core;
                args.push(quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>));
            }
            serve::Mode::Stream { .. } => {
                if task.route.entry.method == Method::Head {
                    continue;
                }
                cases.push(quote! {
                    #[derive(Clone, Copy)]
                    struct #case;
                });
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
        impls.push((
            quote!(#core::manifold::task::Body<#case, #s, ()>),
            quote! {
                let #core::manifold::task::Body { stream, .. } = value;
                Self::#body { stream }
            },
        ));
        if !ends.contains(&end) {
            let end_case = self::case(&flat, &end);
            cases.push(quote! {
                #[derive(Clone, Copy)]
                struct #end_case;
            });
            impls.push((
                quote!(#end_case),
                quote! {
                    let _ = value;
                    Self::#end {}
                },
            ));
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
            inferred: TokenStream::new(),
            name: flat,
        };
    }
    let impls = impls.into_iter().map(|(source, body)| {
        quote! {
            impl<#lifetime #(#params),*> ::core::convert::From<#source>
                for #flat<#lifetime #(#params),*>
            {
                fn from(value: #source) -> Self {
                    #body
                }
            }
        }
    });
    let heads = heads.into_iter().map(|(case, fiber, future, value, head)| {
        quote! {
            // SAFETY: each constructor writes the exact supplied slot once before pinning.
            unsafe impl<#lifetime #(#params),*> #h1::session::raw::Install<
                'd, #fiber, #flat<#lifetime #(#params),*>
            > for #case {
                type Reply = #value;

                fn start<'slot>(
                    self,
                    place: #core::o3::mem::slot::raw::Vacant<'slot, #flat<#lifetime #(#params),*>>,
                    future: #core::o3::mem::slot::Occupied<'_, #fiber>,
                    id: #http::request::Id<'d>,
                    response: #h1::wire::response::Context,
                ) -> #core::o3::mem::slot::Occupied<'slot, #flat<#lifetime #(#params),*>> {
                    place.insert(#flat::#future { future: future.into_inner(), id, response })
                }

                fn defer<'slot>(
                    self,
                    place: #core::o3::mem::slot::raw::Vacant<'slot, #flat<#lifetime #(#params),*>>,
                    reply: #core::o3::mem::slot::Occupied<'_, Self::Reply>,
                    id: #http::request::Id<'d>,
                    response: #h1::wire::response::Context,
                ) -> #core::o3::mem::slot::Occupied<'slot, #flat<#lifetime #(#params),*>> {
                    place.insert(#flat::#head { completed: reply.into_inner(), id, response })
                }
            }
        }
    });
    Flat {
        definition: quote! {
            #(#cases)*
            #[#ns::pin_project::pin_project(project = #project)]
            enum #flat<#lifetime #(#params),*> {
                #(#variants)*
            }
            #(#impls)*
            #(#heads)*
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        inferred: TokenStream::new(),
        name: flat,
    }
}

pub(super) fn queued(
    paths: &Paths,
    spec: &Spec,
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
    let project = format_ident!("{}Projection", flat);
    let lifetime = (!exec.fibers().is_empty()).then(|| quote!('d,));
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut variants = Vec::new();
    let mut has_body = false;
    let mut r_cases = TokenStream::new();
    let mut r_arms = TokenStream::new();
    let r_type = resumable(&flat);
    let r_entry = spec.state_generics.local("__resume_entry");
    let mut c_cases = TokenStream::new();
    let mut tags = Vec::new();
    let mut cases = Vec::new();
    let mut ordinal = 0usize;
    for task in exec.queued().filter(|_| enabled) {
        let route_q = exec.queued_quota(task);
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
                    quote!(#ns::dope::core::executor::task::storage::fixed::schedule::raw::Future<
                        #selected, #f, #http::request::Id<'d>,
                    >),
                    future.clone(),
                    route_q,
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
                    c_cases.extend(quote!(#head = #head_tag,));
                    let selected = case(&flat, &head);
                    cases.push((
                        selected.clone(),
                        ordinal,
                        quote!(#core::manifold::task::Head<#selected, #output, #http::request::Id<'d>>),
                        head.clone(),
                        route_q,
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
        if task.route.entry.method != Method::Head {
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
                route_q,
            ));
            ordinal += 1;
            variants.push(quote! {
                #body { held: bool, #[pin] stream: #s },
            });
            if h2 {
                r_cases.extend(quote!(#body = #body_tag,));
                r_arms.extend(quote! {
                    #r_type::#body => {
                        let mut #r_entry = unsafe { #r_entry.project::<#selected>() };
                        #r_entry.value().clear_held();
                        #r_entry.wake();
                    },
                });
            }
        }
    }
    if variants.is_empty() {
        return Flat {
            definition: TokenStream::new(),
            ty: quote!(()),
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
    let resumes = (h2 && has_body).then(|| {
        let name = resumable(&flat);
        quote! {
            #[repr(#repr)]
            enum #name { #r_cases }
        }
    });
    let finishes = (!c_cases.is_empty()).then(|| {
        let name = completed(&flat);
        quote! {
            #[repr(#repr)]
            enum #name { #c_cases }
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
    let quota_n = exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let quota_t = if quota_n == 0 && !h2 {
        quote!(())
    } else {
        quote!([u32; #quota_n])
    };
    let [entry, quotas, value] = spec
        .state_generics
        .locals(["__entry", "__quotas", "__value"]);
    let [target, source] = spec.state_generics.idents(["__Target", "__Source"]);
    let slot = spec.state_generics.lifetime("slot");
    let cancel = cases
        .iter()
        .map(|(case, _, _, variant, index)| {
            let (_, quota) = quota(*index, quote!(#quotas));
            quote! {
                #project::#variant { .. } => unsafe {
                    <Self as #core::manifold::task::Storage<'d>>::discard(#entry.project::<#case>(), #quota)
                },
            }
        })
        .collect::<Vec<_>>();
    let storage = quote! {
        impl<'d, #(#params),*> #core::manifold::task::Storage<'d>
            for #flat<#lifetime #(#params),*>
        {
            type Quotas = #quota_t;
            fn cancel<#slot, #target: ::core::marker::Copy, #source: #slot>(
                mut #entry: #ns::dope::core::executor::task::storage::fixed::schedule::raw::Record<#slot, 'd, Self, #target, #ns::dope::core::executor::task::storage::fixed::schedule::raw::Attached<#slot, 'd, #source>>,
                #quotas: &mut Self::Quotas,
            ) -> #target {
                let #value = #entry.value();
                match #value.project() { #(#cancel)* }
            }
        }
    };
    let resume = h2.then(|| {
        let native = &paths.h2;
        let symbols = &spec.state_generics;
        let id = symbols.ident("__ResumeID");
        let [value, phase] = symbols.locals(["__resume_value", "__resume_phase"]);
        let selected = if has_body {
            quote!(#r_type)
        } else {
            quote!(::core::convert::Infallible)
        };
        quote! {
            unsafe impl<'d, #(#params,)* #id: #ns::dope::core::driver::route::Identity + 'd>
                #native::server::task::raw::BodyResume<'d, #id>
                for #flat<#lifetime #(#params),*>
            {
                unsafe fn resume<#slot>(
                    mut #r_entry: #ns::dope::core::executor::task::storage::fixed::schedule::raw::Record<#slot, 'd, Self, #native::server::Target<'d, #id>, #ns::dope::core::executor::task::storage::fixed::schedule::raw::Attached<#slot, 'd, #native::server::Target<'d, #id>>>,
                ) {
                    let #phase = {
                        let #value = #r_entry.value();
                        ::core::ptr::NonNull::from(unsafe { #value.get_unchecked_mut() })
                            .cast::<#selected>()
                    };
                    match *unsafe { #phase.as_ref() } { #r_arms }
                }
            }
        }
    });
    let cases = cases.into_iter().map(|(selected, ordinal, value, _, _)| {
        let ordinal = proc_macro2::Literal::usize_unsuffixed(ordinal);
        quote! {
            #[derive(Clone, Copy, Default)]
            #[repr(#repr)]
            enum #selected { #[default] Value = #ordinal }
            unsafe impl<#lifetime #(#params),*>
                #ns::dope::core::executor::task::storage::fixed::schedule::raw::Variant<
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
            #[#ns::pin_project::pin_project(project = #project)]
            #[repr(#repr)]
            enum #flat<#lifetime #(#params),*> { #(#variants)* }
            #(#tags)*
            #resumes
            #finishes
            #fields
            #storage
            #resume
            #(#cases)*
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        inferred: quote!(#flat<#lifetime #(#inferred),*>),
        name: flat,
    }
}
