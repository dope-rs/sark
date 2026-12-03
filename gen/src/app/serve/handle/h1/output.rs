use crate::{
    app::{route::Method, serve::{self, flat, handle::Context}, spec::Spec},
    runtime::paths::Paths,
};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn build(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    flat: &flat::Flat,
) -> TokenStream {
    let target = flat::destination(context.plan.spec);
    let driver = !context.exec.fibers().is_empty();
    let mut impls = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        match &task.route.mode {
            serve::Mode::Fiber { .. } => {
                impls.push(placement(
                    paths,
                    context.plan.spec,
                    flat,
                    &target,
                    task,
                    true,
                    driver,
                ));
                impls.push(placement(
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
                impls.push(placement(
                    paths,
                    context.plan.spec,
                    flat,
                    &target,
                    task,
                    false,
                    driver,
                ));
                if task.route.entry.method != Method::Head {
                    impls.push(placement(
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
        #( #impls )*
    }
}

fn placement(
    paths: &Paths,
    spec: &Spec,
    flat: &flat::Flat,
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
    let [stream, id, done, response, value_f] =
        names.locals(["stream", "id", "completed", "response", "future"]);
    let flat_ty = &flat.generic;
    let phase = flat::name(spec, false);
    let body = task.phase("Body");
    let head = task.phase("Head");
    let end = flat::end(task);
    let future = matches!(task.route.mode, serve::Mode::Fiber { .. });
    let starting = future && !pointer;
    let capture = if pointer || starting {
        quote!(#http::payload::response::dispatch::Sync)
    } else {
        quote!(#http::payload::response::dispatch::Polled)
    };
    let streams =
        !starting && (task.is_stream() || matches!(task.route.mode, serve::Mode::Stream { .. }));
    let omitted = task.route.entry.method == Method::Head;
    let is_head = !pointer && !starting && omitted;
    let driver = (!is_head && (!pointer || driver)).then(|| quote!('d,));
    let params = &flat.parameters;
    let params = (!is_head && !params.is_empty()).then(|| quote!(#params,));
    let head_s = names.ident("__TxStream");
    let stream_t = if !streams {
        quote!(#http::payload::response::dispatch::Never)
    } else if omitted {
        quote!(#head_s)
    } else {
        let stream_t = task.phase("S");
        quote!(#stream_t)
    };
    let stream_p = (streams && omitted).then(|| quote!(#head_s,));
    let (storage, key, lives, extra) = if pointer {
        let key = if streams && !omitted {
            quote!(())
        } else {
            quote!(::core::convert::Infallible)
        };
        (
            quote!(::core::ptr::NonNull<#flat_ty>),
            key,
            TokenStream::new(),
            TokenStream::new(),
        )
    } else if is_head {
        (
            quote!(()),
            quote!(::core::convert::Infallible),
            TokenStream::new(),
            TokenStream::new(),
        )
    } else {
        (
            quote!(#fiber::dope::core::executor::task::storage::fixed::direct::Admit<
                #admit, #brand, 'd, #flat_ty, #domain,
                #http::o3::depot::arena::slab::Heap,
            >),
            quote!(#fiber::dope::core::executor::task::storage::fixed::Id<#brand, 'd, #domain>),
            quote!(#admit, #brand,),
            quote!(#domain,),
        )
    };
    let member = if (pointer && (!streams || omitted)) || (!pointer && !starting && omitted) {
        quote!(::core::convert::Infallible)
    } else if pointer {
        quote!(())
    } else {
        quote!(#http::o3::depot::arena::slab::raw::Anchored<
            #admit, #flat_ty, #domain, { ::core::primitive::u32::MAX },
            false, 1, #http::o3::depot::arena::slab::Heap,
        >)
    };
    let insert = if !streams {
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
    let (done_ty, id_type, defer) = if pointer && future {
        let output = task.phase("O");
        (
            quote!(#output),
            quote!(#http::request::Id<'d>),
            quote! {
                unsafe {
                    self.storage.as_ptr().write(#phase::#head {
                        completed: #done, id: #id, response: #response,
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
            quote!(match #done {}),
        )
    };
    let (end_ty, end_arg, finish) = if pointer && streams && !omitted {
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
    let (id_arg, resp_arg) = if pointer && future {
        (quote!(#id), quote!(#response))
    } else {
        (quote!(_), quote!(_))
    };
    let (fut_ty, start_id, start_r, start) = if starting {
        let fut_ty = task.phase("F");
        let variant = task.phase("Future");
        (
            quote!(#fut_ty),
            quote!(#id),
            quote!(#response),
            quote! {
                self.storage.insert(#phase::#variant {
                    future: #value_f, id: #id, response: #response,
                })
            },
        )
    } else {
        (
            quote!(::core::convert::Infallible),
            quote!(_),
            quote!(_),
            quote!(match #value_f {}),
        )
    };
    quote! {
        impl<#driver #lives #params #extra #stream_p>
            #h1::wire::output::Destination<#stream_t> for #target<#storage, #slot>
        {
            type Key = #key;
            type Member = #member;
            type Capture = #capture;
            type Future = #fut_ty;
            type Completed = #done_ty;
            type Id = #id_type;
            type End = #end_ty;
            fn insert(self, #stream: #stream_t) -> Option<(Self::Key, Self::Member)> {
                #insert
            }
            fn start(
                self, #value_f: Self::Future, #start_id: Self::Id,
                #start_r: #h1::wire::response::Context,
            ) -> (Self::Key, Self::Member) { #start }
            unsafe fn defer(
                self, #done: Self::Completed, #id_arg: Self::Id,
                #resp_arg: #h1::wire::response::Context,
            ) {
                #defer
            }
            unsafe fn end(&self, #end_arg: Self::End) {
                #finish
            }
        }
    }
}
