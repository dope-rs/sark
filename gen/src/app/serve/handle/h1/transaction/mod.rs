use crate::{app::serve, runtime::paths::Paths};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn build(
    paths: &Paths,
    context: &serve::handle::Context<'_, '_, '_>,
    flat: &serve::flat::Flat,
) -> TokenStream {
    let target = serve::flat::destination(context.plan.spec);
    let driver = !context.exec.fibers().is_empty();
    let mut implementations = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        match &task.route.mode {
            serve::Mode::Fiber { .. } => {
                implementations.push(placement(
                    paths,
                    context.plan.spec,
                    flat,
                    &target,
                    task,
                    true,
                    driver,
                ));
                implementations.push(placement(
                    paths,
                    context.plan.spec,
                    flat,
                    &target,
                    task,
                    false,
                    driver,
                ));
            }
            serve::Mode::Stream { .. } => {
                implementations.push(placement(
                    paths,
                    context.plan.spec,
                    flat,
                    &target,
                    task,
                    false,
                    driver,
                ));
                if task.route.entry.method != crate::app::route::Method::Head {
                    implementations.push(placement(
                        paths,
                        context.plan.spec,
                        flat,
                        &target,
                        task,
                        true,
                        driver,
                    ));
                }
            }
            serve::Mode::Sync | serve::Mode::Duplex { .. } => {}
        }
    }
    quote! {
        #( #implementations )*
    }
}

fn placement(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    flat: &serve::flat::Flat,
    target: &syn::Ident,
    task: serve::Task<'_, '_>,
    pointer: bool,
    driver: bool,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let names = &spec.state_generics;
    let slot = task.slot();
    let [admit, brand] = names.lives(["__tx_admit", "__tx_brand"]);
    let [domain] = names.idents(["__TxDomain"]);
    let [stream, id, completed, response, future_value] =
        names.locals(["stream", "id", "completed", "response", "future"]);
    let flat_type = &flat.generic;
    let phase = serve::flat::name(spec, false);
    let body = task.phase("Body");
    let head = task.phase("Head");
    let end = serve::flat::end(task);
    let future = matches!(task.route.mode, serve::Mode::Fiber { .. });
    let starting = future && !pointer;
    let capture = if pointer || starting {
        quote!(#http::payload::response::dispatch::Sync)
    } else {
        quote!(#http::payload::response::dispatch::Polled)
    };
    let streaming =
        !starting && (task.is_stream() || matches!(task.route.mode, serve::Mode::Stream { .. }));
    let omitted = task.route.entry.method == crate::app::route::Method::Head;
    let head_only = !pointer && !starting && omitted;
    let driver = (!head_only && (!pointer || driver)).then(|| quote!('d,));
    let parameters = &flat.parameters;
    let parameters = (!head_only && !parameters.is_empty()).then(|| quote!(#parameters,));
    let head_stream = names.ident("__TxStream");
    let stream_type = if !streaming {
        quote!(#http::payload::response::dispatch::Never)
    } else if omitted {
        quote!(#head_stream)
    } else {
        let stream_type = task.phase("S");
        quote!(#stream_type)
    };
    let stream_parameter = (streaming && omitted).then(|| quote!(#head_stream,));
    let (storage, key, lives, extra) = if pointer {
        let key = if streaming && !omitted {
            quote!(())
        } else {
            quote!(::core::convert::Infallible)
        };
        (
            quote!(::core::ptr::NonNull<#flat_type>),
            key,
            TokenStream::new(),
            TokenStream::new(),
        )
    } else if head_only {
        (
            quote!(()),
            quote!(::core::convert::Infallible),
            TokenStream::new(),
            TokenStream::new(),
        )
    } else {
        (
            quote!(#fiber::dope::core::executor::task::storage::fixed::direct::Admit<
                #admit, #brand, 'd, #flat_type, #domain,
                #http::o3::depot::arena::slab::Heap,
            >),
            quote!(#fiber::dope::core::executor::task::storage::fixed::Id<#brand, 'd, #domain>),
            quote!(#admit, #brand,),
            quote!(#domain,),
        )
    };
    let member = if (pointer && (!streaming || omitted)) || (!pointer && !starting && omitted) {
        quote!(::core::convert::Infallible)
    } else if pointer {
        quote!(())
    } else {
        quote!(#http::o3::depot::arena::slab::raw::Anchored<
            #admit, #flat_type, #domain, { ::core::primitive::u32::MAX },
            false, 1, #http::o3::depot::arena::slab::Heap,
        >)
    };
    let insert = if !streaming {
        quote!(match #stream {})
    } else if omitted {
        quote! { drop(#stream); None }
    } else if pointer {
        quote! {
            unsafe { self.storage.as_ptr().write(#phase::#body { stream: #stream }); }
            Some(((), ()))
        }
    } else {
        quote! { Some(self.storage.insert(#phase::#body { stream: #stream })) }
    };
    let (completed_type, id_type, defer) = if pointer && future {
        let output = task.phase("O");
        (
            quote!(#output),
            quote!(#http::request::Id<'d>),
            quote! {
                unsafe {
                    self.storage.as_ptr().write(#phase::#head {
                        completed: #completed, id: #id, response: #response,
                    });
                }
            },
        )
    } else {
        let id = if starting {
            quote!(#http::request::Id<'d>)
        } else {
            quote!(::core::convert::Infallible)
        };
        (
            quote!(::core::convert::Infallible),
            id,
            quote!(match #completed {}),
        )
    };
    let (end_type, end_parameter, finish) = if pointer && streaming && !omitted {
        (
            quote!(()),
            quote!(_),
            quote!(unsafe { self.storage.as_ptr().write(#phase::#end {}); }),
        )
    } else {
        (
            quote!(::core::convert::Infallible),
            quote!(end),
            quote!(match end {}),
        )
    };
    let (id_parameter, response_parameter) = if pointer && future {
        (quote!(#id), quote!(#response))
    } else {
        (quote!(_), quote!(_))
    };
    let (future_type, start_id, start_response, start) = if starting {
        let future_type = task.phase("F");
        let variant = task.phase("Future");
        (
            quote!(#future_type),
            quote!(#id),
            quote!(#response),
            quote! {
                self.storage.insert(#phase::#variant {
                    future: #future_value, id: #id, response: #response,
                })
            },
        )
    } else {
        (
            quote!(::core::convert::Infallible),
            quote!(_),
            quote!(_),
            quote!(match #future_value {}),
        )
    };
    quote! {
        impl<#driver #lives #parameters #extra #stream_parameter>
            #h1::wire::output::Destination<#stream_type> for #target<#storage, #slot>
        {
            type Key = #key;
            type Member = #member;
            type Capture = #capture;
            type Future = #future_type;
            type Completed = #completed_type;
            type Id = #id_type;
            type End = #end_type;
            fn insert(self, #stream: #stream_type) -> Option<(Self::Key, Self::Member)> {
                #insert
            }
            fn start(
                self, #future_value: Self::Future, #start_id: Self::Id,
                #start_response: #h1::wire::response::Context,
            ) -> (Self::Key, Self::Member) { #start }
            unsafe fn defer(
                self, #completed: Self::Completed, #id_parameter: Self::Id,
                #response_parameter: #h1::wire::response::Context,
            ) {
                #defer
            }
            unsafe fn end(&self, #end_parameter: Self::End) {
                #finish
            }
        }
    }
}
