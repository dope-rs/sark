use proc_macro2::TokenStream;

use crate::{
    json::{field, plan, scalar},
    runtime::paths::Paths,
    types,
};

pub(super) struct Child {
    pub ty: TokenStream,
    pub setup: TokenStream,
    pub step: TokenStream,
    pub release: TokenStream,
}

pub(super) struct Compound<'a> {
    pub(super) paths: &'a Paths,
    pub(super) context: &'a TokenStream,
    pub(super) name: &'a syn::Ident,
    pub(super) admitted: bool,
}

impl Compound<'_> {
    fn step(&self, value: TokenStream) -> TokenStream {
        let http = &self.paths.http;
        let json = &self.paths.json;
        quote::quote! {
            #json::segment::raw::Materialize::step(unsafe {
                #http::o3::mem::slot::raw::Adopt::occupied(::core::ptr::from_mut(#value))
            }, remaining)
        }
    }

    pub(super) fn field(
        &self,
        field: &plan::JsonField,
        stored: &syn::Type,
        selected: &TokenStream,
        stage: &TokenStream,
        next: &TokenStream,
    ) -> syn::Result<Child> {
        let Self {
            paths,
            context,
            name: input,
            admitted,
        } = *self;
        let ns_json = &paths.json;
        let name = &field.name;
        let slot = &field.bind;
        let stopped = admitted.then(|| {
            quote::quote! {
                #input::Admitted(_) => return #ns_json::segment::Outcome::Pending(owner),
            }
        });
        let rejected = admitted.then(|| {
            quote::quote! {
                #input::Admitted(input) => input.release(budget),
            }
        });
        let (job_ty, job_new) = if field.mode.nested && !field.mode.seq {
            (
                quote::quote!(::std::boxed::Box<#ns_json::segment::Decoder<'d, #stored, #context>>),
                quote::quote!(#ns_json::segment::Decoder::try_admitted(&mut input, materializer.__context)),
            )
        } else if field.mode.nested {
            (
                quote::quote!(#ns_json::segment::Nested<'d, <#stored as ::core::iter::IntoIterator>::Item, #context>),
                quote::quote!(#ns_json::segment::Nested::admitted(input, materializer.__context)),
            )
        } else {
            let elem = types::View::new(&field.ty).vector().ok_or_else(|| {
                syn::Error::new_spanned(&field.ty, "#[field(seq)] requires a Vec<T> field")
            })?;
            if !matches!(scalar::Classified::of(elem)?.scalar, scalar::Scalar::Shared) {
                return Err(syn::Error::new_spanned(
                    elem,
                    "unsupported JSON sequence field type",
                ));
            }
            let proof = field::proof_name(field.mode);
            (
                quote::quote!(#ns_json::segment::frames::Frames<'d, #context, #ns_json::#proof<#ns_json::o3::buffer::storage::Shared>>),
                quote::quote!(#ns_json::segment::frames::Frames::admitted(input, materializer.__context)),
            )
        };
        let mutable = (!field.mode.seq).then(|| quote::quote!(mut));
        let retire = if field.mode.seq {
            quote::quote!(#ns_json::segment::raw::Materialize::release(worker, budget))
        } else {
            quote::quote!(worker.release(budget))
        };
        let poll = if field.mode.seq {
            let step = self.step(quote::quote!(worker));
            quote::quote! {
                match #step {
                    #ns_json::segment::Outcome::Ready(value) => {
                        materializer.#slot.write(value);
                        // SAFETY: the terminal worker consumed its payload.
                        unsafe { ::core::ptr::write(phase_ptr, #next); }
                    }
                    #ns_json::segment::Outcome::Pending(child) => {
                        child.into_uninit();
                    }
                    #ns_json::segment::Outcome::Failed(error) => {
                        // SAFETY: the failed worker has consumed its payload.
                        unsafe { ::core::ptr::write(input_ptr, #input::Select); }
                        materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                    }
                }
            }
        } else {
            quote::quote! {
                match worker.poll(remaining, ::core::ops::ControlFlow::Break(())) {
                    ::core::task::Poll::Ready(::core::result::Result::Ok(
                        ::core::ops::ControlFlow::Break(((), value)),
                    )) => {
                        materializer.#slot.write(value);
                        *phase = #next;
                    }
                    ::core::task::Poll::Pending => {}
                    ::core::task::Poll::Ready(::core::result::Result::Ok(
                        ::core::ops::ControlFlow::Continue(error),
                    )) => match error {},
                    ::core::task::Poll::Ready(::core::result::Result::Err(error)) => {
                        materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                    }
                }
            }
        };
        let job_new = if field.mode.seq {
            job_new
        } else {
            quote::quote! {
                match #job_new {
                    ::core::result::Result::Ok(worker) => worker,
                    ::core::result::Result::Err(error) => {
                        phase.put(#stage(#input::Admitted(input)));
                        materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error.into()));
                        return #ns_json::segment::Outcome::Pending(owner);
                    }
                }
            }
        };
        let address = field.mode.seq.then(|| {
            quote::quote! {
                let input_ptr = ::core::ptr::from_mut(&mut *state);
            }
        });
        let setup = quote::quote! {
            #selected => {
                let #mutable input = input;
                let worker = #job_new;
                phase.put(#stage(#input::Worker(worker)));
            }
        };
        let step = quote::quote! {
            #stage(state) => {
                #address
                match state {
                    #input::Select => match materializer.__document.select(#selected) {
                        ::core::result::Result::Ok(true) => continue,
                        rejected => {
                            let error = match rejected {
                                ::core::result::Result::Err(error) => error.into(),
                                _ => #ns_json::parsing::Error::Missing(#name),
                            };
                            materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                        }
                    },
                    #input::Worker(worker) => { #poll }
                    #stopped
                }
                return #ns_json::segment::Outcome::Pending(owner);
            }
        };
        let release = quote::quote! {
            #stage(state) => {
                let progress = match state {
                    #input::Worker(worker) => #retire,
                    #rejected
                    #input::Select => ::core::task::Poll::Ready(()),
                };
                if progress.is_pending() { return ::core::task::Poll::Pending; }
            }
        };
        Ok(Child {
            ty: job_ty,
            setup,
            step,
            release,
        })
    }
}
