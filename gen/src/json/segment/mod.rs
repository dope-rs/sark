use proc_macro2::TokenStream;
use syn::visit_mut::VisitMut;

use crate::{
    json::{field, plan},
    runtime::paths::Paths,
    types,
};

mod compound;
pub(super) mod task;
mod value;

pub(super) fn decode(
    paths: &Paths,
    name: &syn::Ident,
    fields: &[plan::JsonField],
    order: TokenStream,
    schema: Vec<TokenStream>,
    marker: &syn::Ident,
    imports: &mut types::Imports,
) -> syn::Result<TokenStream> {
    let ns_core = &paths.core;
    let scoped = quote::format_ident!("{}Scoped", name);
    let count = fields.len();
    let contract = quote::quote! {
        type Fields = #ns_core::json::segment::Fields<#count>;
        const SCHEMA: <Self::Fields as #ns_core::json::segment::Layout>::Schema<'static> = SCHEMA;
    };
    let owned = emit(paths, name, fields, &contract, None, imports)?;
    let request = emit(paths, &scoped, fields, &contract, Some(marker), imports)?;
    Ok(quote::quote! {
        use super::{#name, #scoped};
        const SCHEMA: &#ns_core::json::segment::Schema<'_, #count> = &#ns_core::json::segment::Schema::new(#order, [#(#schema,)*]);
        #owned
        #request
    })
}

fn emit(
    paths: &Paths,
    value: &syn::Ident,
    fields: &[plan::JsonField],
    schema: &TokenStream,
    marker: Option<&syn::Ident>,
    imports: &mut types::Imports,
) -> syn::Result<TokenStream> {
    let ns_core = &paths.core;
    let request = marker.is_some();
    let count = fields.len();
    let table = quote::quote!(#ns_core::json::segment::Fields<#count>);

    let (imp, target, lives, context) = if request {
        (
            quote::quote!(<'req>),
            quote::quote!(#value<'req>),
            quote::quote!(<'d, 'req>),
            quote::quote!(#ns_core::request::Id<'req>),
        )
    } else {
        (
            quote::quote!(),
            quote::quote!(#value),
            quote::quote!(<'d>),
            quote::quote!(()),
        )
    };
    let marker = marker.map(|marker| quote::quote!(#marker: ::core::marker::PhantomData,));
    if fields.is_empty() {
        return Ok(quote::quote! {
            impl #imp #ns_core::json::segment::Decode<#context> for #target {
                type State<'d> = #ns_core::json::segment::Ready<'d, Self, #table>;

                #schema

                fn start<'d>(
                    document: #ns_core::json::segment::Document<'d, #table>,
                    _: #context,
                ) -> Self::State<'d> {
                    #ns_core::json::segment::Ready::new(
                        Self { #marker },
                        document,
                    )
                }

                fn release(
                    &mut self,
                    _: &mut ::core::primitive::usize,
                ) -> ::core::task::Poll<()> {
                    ::core::task::Poll::Ready(())
                }
            }
        });
    };

    let state = quote::format_ident!("__{}SegmentedState", value);
    let input = quote::format_ident!("__{}SegmentedInput", value);
    let selected = quote::format_ident!("__{}SegmentedField", value);
    let workers = fields
        .iter()
        .filter(|field| field.mode.nested || field.mode.seq)
        .count();
    let compound = workers != 0;
    let admitted = fields
        .iter()
        .any(|field| field.mode.nested && !field.mode.seq);
    let slots = fields.iter().map(|f| &f.bind);
    let names = fields.iter().map(|f| &f.ident);
    let mut variants = Vec::with_capacity(workers);
    let mut setups = Vec::with_capacity(workers);
    let mut selects = Vec::with_capacity(workers);
    let mut releases = Vec::with_capacity(workers);
    let mut complete = Vec::with_capacity(workers);
    let mut leaves = Vec::with_capacity(count);
    let quota = if compound {
        quote::quote!(budget)
    } else {
        quote::quote!(_)
    };
    let nested = compound::Compound {
        paths,
        context: &context,
        name: &input,
        others: admitted || workers > 1,
    };
    let life = request.then(|| syn::parse_quote!('req));
    for (index, field) in fields.iter().enumerate() {
        let mapped;
        let ty = if let Some(life) = &life {
            mapped = field
                .mode
                .project(paths, &field.ty, field::Projection::Task(life))?;
            &mapped
        } else {
            &field.ty
        };
        let mut ty = field::proof_type(paths, ty, field.mode)?;
        imports.visit_type_mut(&mut ty);
        let slot = &field.bind;
        let (step, release) = if field.mode.nested || field.mode.seq {
            let current = quote::format_ident!("Field{index}");
            let child = nested.field(
                field,
                &ty,
                &quote::quote!(#selected::#current),
                &quote::quote!(#input::#current),
            )?;
            let ordinal = proc_macro2::Literal::usize_unsuffixed(index);
            selects.push(quote::quote!(#current = #ordinal));
            let job = child.ty;
            variants.push(quote::quote!(#current(#job)));
            setups.push(child.setup);
            releases.push(child.release);
            let ident = &field.ident;
            let [prefix, member] = value::release(
                paths,
                field,
                &ty,
                [quote::quote!(stored), quote::quote!(&mut self.#ident)],
                &context,
            );
            complete.push(member);
            let release = quote::quote! {
                if let ::core::option::Option::Some(stored) = place.get_mut() { #prefix }
            };
            (child.step, release)
        } else {
            let scalar = value::scalar(paths, field, index, request)?;
            let step = quote::quote! {
                match #scalar {
                    ::core::result::Result::Ok(value) => place.insert(value),
                    ::core::result::Result::Err(error) => {
                        self.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                        return ::core::task::Poll::Pending;
                    }
                }
                let ::core::option::Option::Some(next) = ::core::num::NonZero::new(remaining.get() - 1) else {
                    return ::core::task::Poll::Pending;
                };
                remaining = next;
            };
            (step, TokenStream::new())
        };
        leaves.push(value::Tree {
            ty: quote::quote!((#ty,)),
            pattern: quote::quote!((#slot,)),
            step,
            release,
        });
    }
    let value::Tree {
        ty,
        pattern,
        step,
        release: partial,
    } = value::tree(paths, &mut leaves);
    let (storage, init, reset, poll, release) = if compound {
        let rejected =
            admitted.then(|| quote::quote!(#input::Admitted(input) => input.release(budget),));
        (
            quote::quote!(__document: #ns_core::json::segment::Project<'d, #table, #input #lives, #selected>,),
            quote::quote!(__document: document.project(#input::Select),),
            quote::quote!(self.__document.reset();),
            quote::quote! {
                let (document, phase) = match self.__document.poll(&mut remaining.get()) {
                    ::core::result::Result::Ok(::core::task::Poll::Ready(::core::ops::ControlFlow::Continue(parts))) => parts,
                    ::core::result::Result::Ok(::core::task::Poll::Ready(::core::ops::ControlFlow::Break((field, phase, input)))) => {
                        match field {
                            #(#setups,)*
                        }
                        return ::core::task::Poll::Pending;
                    }
                    ::core::result::Result::Ok(::core::task::Poll::Pending) => {
                        return ::core::task::Poll::Pending;
                    }
                    ::core::result::Result::Err(error) => {
                        self.__error = ::core::option::Option::Some(::core::result::Result::Err(error.into()));
                        return ::core::task::Poll::Pending;
                    }
                };
            },
            quote::quote! {
                if let ::core::ops::ControlFlow::Continue((_, phase)) = self.__document.parts() {
                    let progress = match phase {
                        #input::Select => ::core::task::Poll::Ready(()),
                        #rejected
                        #(#releases,)*
                    };
                    if progress.is_pending() { return ::core::task::Poll::Pending; }
                }
            },
        )
    } else {
        (
            quote::quote!(__document: #ns_core::json::segment::Document<'d, #table>,),
            quote::quote!(__document: document,),
            TokenStream::new(),
            quote::quote!(let document = &self.__document;),
            TokenStream::new(),
        )
    };
    let partial = compound.then(|| {
        quote::quote! {
            let place = self.__fields.fields();
            #partial
        }
    });
    let tags = compound.then(|| {
        let rejected =
            admitted.then(|| quote::quote!(Admitted(#ns_core::json::segment::Admitted<'d>),));
        quote::quote! {
            #[derive(::core::default::Default)]
            enum #input #lives {
                #[default]
                Select,
                #rejected
                #(#variants,)*
            }

            #[derive(::core::clone::Clone, ::core::marker::Copy)]
            enum #selected {
                #(#selects,)*
            }

            impl ::core::convert::From<#selected> for ::core::primitive::usize {
                fn from(field: #selected) -> Self {
                    field as Self
                }
            }

            impl #lives ::core::ops::Drop for #state #lives {
                fn drop(&mut self) {
                    #reset
                }
            }
        }
    });
    let raw = quote::quote!(#ns_core::o3::mem::slot::raw);
    Ok(quote::quote! {
        #tags

        #[doc(hidden)]
        pub struct #state #lives {
            __context: #context,
            __fields: #raw::Prefix<#ty>,
            #storage
            __error: ::core::option::Option<::core::result::Result<(), #ns_core::json::parsing::Error<'d>>>,
        }

        impl #lives #ns_core::json::segment::Materialize<'d, #target> for #state #lives {
            fn step(
                &mut self,
                budget: ::core::num::NonZero<::core::primitive::usize>,
            ) -> ::core::task::Poll<::core::result::Result<#target, #ns_core::json::parsing::Error<'d>>> {
                if self.__error.is_some() {
                    let mut remaining = budget.get();
                    if #ns_core::json::segment::Materialize::release(self, &mut remaining).is_pending() {
                        return ::core::task::Poll::Pending;
                    }
                    return match self.__error.take() {
                        ::core::option::Option::Some(::core::result::Result::Err(error)) =>
                            ::core::task::Poll::Ready(::core::result::Result::Err(error)),
                        error => {
                            self.__error = error;
                            ::core::task::Poll::Pending
                        }
                    };
                }
                let mut remaining = budget;
                loop {
                    #poll
                    match self.__fields.stage() {
                        #raw::Stage::Next(place) => { #step }
                        #raw::Stage::Done(full) => {
                            let mut next = remaining.get();
                            if self.__document.retire(&mut next).is_pending() {
                                return ::core::task::Poll::Pending;
                            }
                            let #pattern = full.take();
                            return ::core::task::Poll::Ready(::core::result::Result::Ok(#value {
                                #(#names: #slots,)* #marker
                            }));
                        }
                        #raw::Stage::Released => return ::core::task::Poll::Pending,
                    }
                }
            }

            fn release(
                &mut self,
                budget: &mut ::core::primitive::usize,
            ) -> ::core::task::Poll<()> {
                self.__error.get_or_insert(::core::result::Result::Ok(()));
                if ::core::matches!(self.__fields.stage(), #raw::Stage::Released) {
                    return ::core::task::Poll::Ready(());
                }
                #release
                if self.__document.retire(budget).is_pending() {
                    return ::core::task::Poll::Pending;
                }
                #partial
                if *budget == 0 { return ::core::task::Poll::Pending; }
                *budget -= 1;
                #reset
                self.__fields = #raw::Prefix::RELEASED;
                ::core::task::Poll::Ready(())
            }
        }

        impl #imp #ns_core::json::segment::Decode<#context> for #target {
            type State<'d> = #state #lives;
            #schema

            fn start<'d>(document: #ns_core::json::segment::Document<'d, #table>, context: #context) -> Self::State<'d> {
                #state {
                    __context: context,
                    #init
                    __error: ::core::option::Option::None,
                    __fields: #raw::Prefix::default(),
                }
            }

            fn release(
                &mut self,
                #quota: &mut ::core::primitive::usize,
            ) -> ::core::task::Poll<()> {
                #(#complete)*
                ::core::task::Poll::Ready(())
            }
        }
    })
}
