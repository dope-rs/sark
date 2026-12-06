use proc_macro2::TokenStream;

use crate::{
    json::{field, plan, scalar},
    runtime::paths::Paths,
    types,
};

pub(super) struct Child {
    pub ty: TokenStream,
    pub step: TokenStream,
    pub release: TokenStream,
}

pub(super) struct Input<'a> {
    pub(super) paths: &'a Paths,
    pub(super) context: &'a TokenStream,
    pub(super) name: &'a syn::Ident,
    pub(super) admitted: bool,
}

impl Input<'_> {
    pub(super) fn field(
        &self,
        field: &plan::JsonField,
        stored: &syn::Type,
        index: usize,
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
        let ns_http = &paths.http;
        let name = &field.name;
        let slot = &field.bind;
        let stopped = if admitted {
            quote::quote!(#input::Released | #input::Admitted(..))
        } else {
            quote::quote!(#input::Released)
        };
        let rejected = admitted.then(|| {
            quote::quote! {
                #input::Admitted(document, input) => {
                    if input.release(budget).is_pending() || document.retire(budget).is_pending() {
                        return ::core::task::Poll::Pending;
                    }
                }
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
        let complete = quote::quote! {
            let document = unsafe { ::core::ptr::read(document) };
            materializer.#slot.write(#slot);
            unsafe { ::core::ptr::write(phase_ptr, #next); }
        };
        let poll = if field.mode.seq {
            quote::quote! {
                let child = unsafe {
                    #ns_http::o3::mem::slot::raw::Vacant::new(&mut *
                        ::core::ptr::from_mut(worker).cast::<::core::mem::MaybeUninit<#job_ty>>()
                    ).assume_init()
                };
                match #ns_json::segment::raw::Materialize::step(child, remaining) {
                    #ns_json::segment::Outcome::Ready(#slot) => { #complete }
                    #ns_json::segment::Outcome::Pending(child) => {
                        child.into_uninit();
                    }
                    #ns_json::segment::Outcome::Failed(error) => {
                        let document = unsafe { ::core::ptr::read(document) };
                        unsafe { ::core::ptr::write(input_ptr, #input::Document(document)); }
                        materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                    }
                }
            }
        } else {
            quote::quote! {
                match worker.poll(remaining, ::core::ops::ControlFlow::Break(())) {
                    ::core::task::Poll::Ready(::core::result::Result::Ok(
                        ::core::ops::ControlFlow::Break(((), #slot)),
                    )) => {
                        let worker = unsafe { ::core::ptr::read(worker) };
                        #complete
                        ::core::mem::drop(worker);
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
                        unsafe { ::core::ptr::write(input_ptr, #input::Admitted(document, input)); }
                        materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error.into()));
                        return #ns_json::segment::Outcome::Pending(owner);
                    }
                }
            }
        };
        let step = quote::quote! {
            #stage(state) => {
                let input_ptr = ::core::ptr::from_mut(&mut *state);
                loop {
                    match state {
                        #input::Worker(document, worker) => {
                            #poll
                            return #ns_json::segment::Outcome::Pending(owner);
                        }
                        #input::Document(document) => {
                            match document.project_at(#index) {
                                ::core::result::Result::Ok(::core::option::Option::Some(project)) => {
                                    *state = #input::Project(project);
                                }
                                ::core::result::Result::Ok(::core::option::Option::None) => {
                                    materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(
                                        #ns_json::parsing::Error::Missing(#name),
                                    ));
                                    return #ns_json::segment::Outcome::Pending(owner);
                                }
                                ::core::result::Result::Err(error) => {
                                    materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error.into()));
                                    return #ns_json::segment::Outcome::Pending(owner);
                                }
                            }
                        }
                        #input::Project(project) => {
                            let child = unsafe {
                                #ns_http::o3::mem::slot::raw::Vacant::new(&mut *
                                    ::core::ptr::from_mut(project).cast::<::core::mem::MaybeUninit<#ns_json::segment::Project<'d>>>()
                                ).assume_init()
                            };
                            match #ns_json::segment::raw::Materialize::step(child, remaining) {
                                #ns_json::segment::Outcome::Ready((document, #mutable input)) => {
                                    let worker = #job_new;
                                    unsafe { ::core::ptr::write(input_ptr, #input::Worker(document, worker)); }
                                }
                                #ns_json::segment::Outcome::Pending(child) => {
                                    child.into_uninit();
                                }
                                #ns_json::segment::Outcome::Failed(error) => {
                                    unsafe { ::core::ptr::write(input_ptr, #input::Released); }
                                    materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                                }
                            }
                            return #ns_json::segment::Outcome::Pending(owner);
                        }
                        #stopped => return #ns_json::segment::Outcome::Pending(owner),
                    }
                }
            }
        };
        let release = quote::quote! {
            #stage(state) => {
                match state {
                    #input::Document(document) => {
                        if document.retire(budget).is_pending() {
                            return ::core::task::Poll::Pending;
                        }
                    }
                    #input::Project(project) => {
                        if #ns_json::segment::raw::Materialize::release(project, budget).is_pending() {
                            return ::core::task::Poll::Pending;
                        }
                    }
                    #input::Worker(document, worker) => {
                        if #retire.is_pending() || document.retire(budget).is_pending() {
                            return ::core::task::Poll::Pending;
                        }
                    }
                    #rejected
                    #input::Released => {}
                }
            }
        };
        Ok(Child {
            ty: job_ty,
            step,
            release,
        })
    }
}
