use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{app::serve, runtime::paths::Paths};

pub(super) struct Flat {
    pub(super) definition: TokenStream,
    pub(super) ty: TokenStream,
    pub(super) mode: syn::Ident,
    pub(super) parameters: TokenStream,
    pub(super) generic: TokenStream,
    pub(super) body_tags: Vec<usize>,
}

pub(super) fn name(spec: &crate::app::spec::Spec, queued: bool) -> syn::Ident {
    format_ident!(
        "__{}{}",
        spec.name,
        if queued { "Queued" } else { "Direct" }
    )
}

pub(super) fn body_layout(spec: &crate::app::spec::Spec) -> syn::Ident {
    format_ident!("__{}QueuedBody", spec.name)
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

pub(super) fn counts(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
    queued: bool,
) -> TokenStream {
    let ns = &paths.fiber;
    let [tasks, quotas, total] = spec.state_generics.locals(["tasks", "quotas", "__total"]);
    let tasks_in_plane = exec
        .tasks()
        .iter()
        .filter(|task| !queued || matches!(task.route.mode, serve::Mode::Fiber { .. }));
    let capacities: Vec<_> = tasks_in_plane
        .clone()
        .filter_map(|task| task.capacity())
        .collect();
    if capacities.is_empty() {
        return TokenStream::new();
    }
    let indexes: Vec<_> = (0..capacities.len()).collect();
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
            (#quotas, 0u32 #(.saturating_add(#quotas[#indexes]))*)
        };
        #limit
    }
}

pub(super) fn remove(
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
    queued: bool,
    entry: &syn::Ident,
    quotas: TokenStream,
) -> TokenStream {
    let flat = name(spec, queued);
    let arms: Vec<_> = exec.tasks().iter().filter_map(|task| {
        let index = if queued {
            let serve::Mode::Fiber { fiber, .. } = &task.route.mode else { return None };
            fiber.quota?
        } else { task.quota()? };
        let future = task.phase("Future");
        let head = task.phase("Head");
        let body = task.phase("Body");
        let end = end(*task);
        let phases = match &task.route.mode {
            serve::Mode::Fiber { fiber, .. } if queued && !fiber.stream => quote!(#flat::#future { .. }),
            serve::Mode::Fiber { fiber, .. } if fiber.stream => {
                quote!(#flat::#future { .. } | #flat::#head { .. } | #flat::#body { .. } | #flat::#end { .. })
            }
            serve::Mode::Fiber { .. } => quote!(#flat::#future { .. } | #flat::#head { .. }),
            serve::Mode::Stream { .. } => quote!(#flat::#body { .. } | #flat::#end { .. }),
            serve::Mode::Sync | serve::Mode::Duplex { .. } => return None,
        };
        Some(quote!(#phases => Some(&mut #quotas[#index]),))
    }).collect();
    if arms.is_empty() {
        return quote!(#entry.remove(););
    }
    let quota = spec.state_generics.local("__quota");
    let total = if queued {
        exec.fibers().len()
    } else {
        exec.tasks().len()
    };
    let other = (arms.len() < total).then(|| quote!(_ => None));
    quote! {
        let #quota = match #entry.get() { #(#arms)* #other };
        #entry.remove();
        if let Some(#quota) = #quota { *#quota += 1; }
    }
}

fn direct(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
) -> Flat {
    let ns = &paths.fiber;
    let http = &paths.http;
    let h1 = &paths.h1;
    let flat = name(spec, false);
    let projection = format_ident!("{}Projection", flat);
    let mode = format_ident!("{}Mode", flat);
    if exec.tasks().is_empty() {
        return Flat {
            definition: TokenStream::new(), ty: quote!(()), mode,
            parameters: TokenStream::new(), generic: quote!(()), body_tags: Vec::new(),
        };
    }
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
                let output = task.fiber_output(paths, spec.state.ty());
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
                if !fiber.stream {
                    continue;
                }
                let route = task.route();
                let state = spec.state.ty();
                args.push(quote! {
                    <<#route as #ns::manifold::runtime::TaskRoute<'d, #state>>::Output
                        as #http::payload::response::dispatch::Response<'d, 'd, #route>>::Stream
                });
            }
            serve::Mode::Stream { .. } => {
                args.push(crate::app::spec::store_stream(paths, task.route(), spec.state.ty()).0);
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
    Flat {
        definition: quote! {
            #[#ns::pin_project::pin_project(project = #projection)]
            enum #flat<#lifetime #(#params),*> {
                #(#variants)*
            }
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        mode,
        parameters: quote!(#(#params),*),
        generic: quote!(#flat<#lifetime #(#params),*>),
        body_tags: Vec::new(),
    }
}

pub(super) fn queued(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
) -> Flat {
    let ns = &paths.fiber;
    let http = &paths.http;
    let flat = name(spec, true);
    let projection = format_ident!("{}Projection", flat);
    let mode = format_ident!("{}Mode", flat);
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut variants = Vec::new();
    let mut body_tags = Vec::new();
    let mut ordinal = 0usize;
    let mut held = Vec::new();
    let mut ends = Vec::new();
    for (task, fiber) in exec.fibers() {
        let future = task.phase("Future");
        let f = task.phase("F");
        let actual = &fiber.future;
        params.push(quote!(#f));
        args.push(quote!(#actual));
        variants.push(quote! {
            #future {
                #[pin] future: #f,
                id: #http::request::Id<'d>,
            },
        });
        ordinal += 1;
        let error = if fiber.stream { quote!(Active) } else { quote!(Absent) };
        held.push(quote! {
            #projection::#future { .. } =>
                Err(#ns::dope_fiber::task::storage::fixed::schedule::result::Error::#error),
        });
        if fiber.stream {
            let head = task.phase("Head");
            let body = task.phase("Body");
            let end = end(*task);
            let o = task.phase("O");
            let s = task.phase("S");
            let route = task.route();
            let state = spec.state.ty();
            let output = task.fiber_output(paths, state);
            params.push(quote!(#o));
            args.push(output);
            params.push(quote!(#s));
            args.push(quote! {
                <<#route as #ns::manifold::runtime::TaskRoute<'d, #state>>::Output
                    as #http::payload::response::dispatch::Response<'d, 'd, #route>>::Stream
            });
            body_tags.push(ordinal + 1);
            ordinal += 2;
            variants.push(quote! {
                #head { completed: #o, id: #http::request::Id<'d>, held: bool },
                #body { #[pin] stream: #s, held: bool },
            });
            held.push(quote! {
                #projection::#head { held, .. } | #projection::#body { held, .. } => Ok(held),
            });
            if !ends.contains(&end) {
                variants.push(quote!(#end { held: bool },));
                ordinal += 1;
                held.push(quote!(#projection::#end { held } => Ok(held),));
                ends.push(end);
            }
        }
    }
    if variants.is_empty() {
        return Flat {
            definition: TokenStream::new(),
            ty: quote!(()),
            mode,
            parameters: TokenStream::new(),
            generic: quote!(()),
            body_tags,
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
    let layout = body_layout(spec);
    let fields = (!body_tags.is_empty()).then(|| quote! {
        #[repr(C)]
        struct #layout<S> {
            tag: #repr,
            stream: ::core::mem::MaybeUninit<S>,
            held: ::core::mem::MaybeUninit<bool>,
        }
    });
    Flat {
        definition: quote! {
            #[#ns::pin_project::pin_project(project = #projection)]
            #[repr(#repr)]
            enum #flat<'d, #(#params),*> { #(#variants)* }
            #fields

            struct #mode;

            // SAFETY: each returned flag belongs to that retained phase.
            unsafe impl<'d, #(#params),*>
                #ns::dope_fiber::task::storage::fixed::schedule::Mode<'d, #flat<'d, #(#params),*>>
                for #mode
            {
                const INITIAL: Self = Self;

                fn held<'a>(&'a mut self, fiber: ::core::pin::Pin<&'a mut #flat<'d, #(#params),*>>)
                    -> Result<&'a mut bool, #ns::dope_fiber::task::storage::fixed::schedule::result::Error>
                {
                    match fiber.project() { #(#held)* }
                }
            }
        },
        ty: quote!(#flat<'d, #(#args),*>),
        mode,
        parameters: quote!(#(#params),*),
        generic: quote!(#flat<'d, #(#params),*>),
        body_tags,
    }
}

pub(super) fn build(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    exec: &serve::Execution<'_, '_>,
    queued: bool,
) -> Flat {
    if queued { self::queued(paths, spec, exec) } else { direct(paths, spec, exec) }
}
