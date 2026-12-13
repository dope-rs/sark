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
    pub(super) others: bool,
}

impl Compound<'_> {
    pub(super) fn field(
        &self,
        field: &plan::JsonField,
        stored: &syn::Type,
        selected: &TokenStream,
        stage: &TokenStream,
    ) -> syn::Result<Child> {
        let Self {
            paths,
            context,
            name: input,
            others,
        } = *self;
        let ns_core = &paths.core;
        let name = &field.name;
        let stopped = others.then(|| quote::quote!(_ => ::core::unreachable!("worker"),));
        let (job_ty, job_new) = if field.mode.nested && !field.mode.seq {
            (
                quote::quote!(::std::boxed::Box<#ns_core::json::segment::Decoder<'d, #stored, #context>>),
                quote::quote!(#ns_core::json::segment::Decoder::try_admitted(&mut input, self.__context)),
            )
        } else if field.mode.nested {
            (
                quote::quote!(#ns_core::json::segment::Nested<'d, <#stored as ::core::iter::IntoIterator>::Item, #context>),
                quote::quote!(#ns_core::json::segment::Nested::admitted(input, self.__context)),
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
                quote::quote!(#ns_core::json::segment::frames::Frames<'d, #context, #ns_core::json::#proof<#ns_core::o3::buffer::storage::Shared>>),
                quote::quote!(#ns_core::json::segment::frames::Frames::admitted(input, self.__context)),
            )
        };
        let mutable = (!field.mode.seq).then(|| quote::quote!(mut));
        let retire = if field.mode.seq {
            quote::quote!(#ns_core::json::segment::Materialize::release(worker, budget))
        } else {
            quote::quote!(worker.release(budget))
        };
        let (poll, value, failure, waiting) = if field.mode.seq {
            (
                quote::quote!(#ns_core::json::segment::Materialize::step(worker, remaining)),
                quote::quote!(value),
                quote::quote!(*phase = #input::Select;),
                TokenStream::new(),
            )
        } else {
            (
                quote::quote!(worker.poll(remaining, ::core::ops::ControlFlow::Break(()))),
                quote::quote!(::core::ops::ControlFlow::Break(((), value))),
                TokenStream::new(),
                quote::quote! {
                    ::core::task::Poll::Ready(::core::result::Result::Ok(
                        ::core::ops::ControlFlow::Continue(error),
                    )) => match error {},
                },
            )
        };
        let job_new = if field.mode.seq {
            job_new
        } else {
            quote::quote! {
                match #job_new {
                    ::core::result::Result::Ok(worker) => worker,
                    ::core::result::Result::Err(error) => {
                        phase.put(#input::Admitted(input));
                        self.__error = ::core::option::Option::Some(::core::result::Result::Err(error.into()));
                        return ::core::task::Poll::Pending;
                    }
                }
            }
        };
        let setup = quote::quote! {
            #selected => {
                let #mutable input = input;
                let worker = #job_new;
                phase.put(#stage(worker));
            }
        };
        let step = quote::quote! {
            match phase {
                #input::Select => {
                    let error = match self.__document.select(#selected) {
                        ::core::result::Result::Ok(true) => continue,
                        ::core::result::Result::Ok(false) => #ns_core::json::parsing::Error::Missing(#name),
                        ::core::result::Result::Err(error) => error.into(),
                    };
                    self.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                }
                #stage(worker) => match #poll {
                    ::core::task::Poll::Ready(::core::result::Result::Ok(#value)) => {
                        place.insert(value);
                        *phase = #input::Select;
                    }
                    ::core::task::Poll::Pending => {}
                    #waiting
                    ::core::task::Poll::Ready(::core::result::Result::Err(error)) => {
                        #failure
                        self.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                    }
                },
                #stopped
            }
            return ::core::task::Poll::Pending;
        };
        let release = quote::quote!(#stage(worker) => #retire);
        Ok(Child {
            ty: job_ty,
            setup,
            step,
            release,
        })
    }
}
