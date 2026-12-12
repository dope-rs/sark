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
    let ns_json = &paths.json;
    let scoped = quote::format_ident!("{}Scoped", name);
    let count = fields.len();
    let contract = quote::quote! {
        type Fields = #ns_json::segment::Fields<#count>;
        const SCHEMA: <Self::Fields as #ns_json::segment::Layout>::Schema<'static> = SCHEMA;
    };
    let owned = emit(paths, name, fields, &contract, None, imports)?;
    let request = emit(paths, &scoped, fields, &contract, Some(marker), imports)?;
    Ok(quote::quote! {
        use super::{#name, #scoped};
        const SCHEMA: &#ns_json::segment::Schema<'_, #count> = &#ns_json::segment::Schema::new(#order, [#(#schema,)*]);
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
    let ns_json = &paths.json;
    let ns_http = &paths.http;
    let request = marker.is_some();
    let count = fields.len();
    let table = quote::quote!(#ns_json::segment::Fields<#count>);

    let (imp, target, lives, context) = if request {
        (
            quote::quote!(<'req>),
            quote::quote!(#value<'req>),
            quote::quote!(<'d, 'req>),
            quote::quote!(#ns_http::request::Id<'req>),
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
            impl #imp #ns_json::segment::Decode<#context> for #target {
                type State<'d> = #ns_json::segment::Ready<'d, Self, #table>;

                #schema

                fn start<'d>(
                    document: #ns_json::segment::Document<'d, #table>,
                    _: #context,
                ) -> Self::State<'d> {
                    #ns_json::segment::Ready::new(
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
    let phase = quote::format_ident!("__{}SegmentedPhase", value);
    let input = quote::format_ident!("__{}SegmentedInput", value);
    let selected = quote::format_ident!("__{}SegmentedField", value);
    let compound = fields
        .iter()
        .any(|field| field.mode.nested || field.mode.seq);
    let admitted = fields
        .iter()
        .any(|field| field.mode.nested && !field.mode.seq);
    let rejected = admitted.then(|| quote::quote!(Admitted(#ns_json::segment::Admitted<'d>),));
    let job_life = admitted.then(|| quote::quote!('d,));
    let worker = compound.then(|| {
        quote::quote! {
            enum #input<#job_life W> {
                Select,
                Worker(W),
                #rejected
            }
        }
    });
    let phases = (0..fields.len())
        .map(|index| quote::format_ident!("Field{index}"))
        .collect::<Vec<_>>();
    let entries = phases
        .iter()
        .zip(fields)
        .map(|(variant, field)| {
            if field.mode.nested || field.mode.seq {
                quote::quote!(#phase::#variant(#input::Select))
            } else {
                quote::quote!(#phase::#variant)
            }
        })
        .collect::<Vec<_>>();
    let first = &entries[0];
    let patterns = phases.iter().zip(fields).map(|(variant, field)| {
        if field.mode.nested || field.mode.seq {
            quote::quote!(#phase::#variant(_))
        } else {
            quote::quote!(#phase::#variant)
        }
    });
    let stored = fields
        .iter()
        .map(|field| {
            let ty = if request {
                field
                    .mode
                    .task_type(paths, &field.ty, &syn::parse_quote!('req))?
            } else {
                field.ty.clone()
            };
            let mut ty = field::proof_type(paths, &ty, field.mode)?;
            imports.visit_type_mut(&mut ty);
            Ok(ty)
        })
        .collect::<syn::Result<Vec<_>>>()?;
    let scope = compound.then_some(&lives);
    let slots = fields.iter().map(|f| &f.bind).collect::<Vec<_>>();
    let names = fields.iter().map(|f| &f.ident);
    let indices = (0..fields.len()).collect::<Vec<_>>();
    let mut variants = Vec::with_capacity(count);
    let mut setups = Vec::new();
    let mut selects = Vec::new();
    let mut steps = Vec::with_capacity(count);
    let mut releases = Vec::with_capacity(count);
    let mut partial = Vec::new();
    let mut complete = Vec::new();
    let quota = if compound {
        quote::quote!(budget)
    } else {
        quote::quote!(_)
    };
    let nested = compound::Compound {
        paths,
        context: &context,
        name: &input,
        admitted,
    };
    let address = fields.iter().any(|field| field.mode.seq).then(|| {
        quote::quote! {
            let phase_ptr = ::core::ptr::from_mut(&mut *phase);
        }
    });
    let done = quote::quote!(#phase::Done);
    for (index, ((field, ty), current)) in fields.iter().zip(&stored).zip(&phases).enumerate() {
        let stage = quote::quote!(#phase::#current);
        let next = entries.get(index + 1).unwrap_or(&done);
        let slot = &field.bind;
        if field.mode.nested || field.mode.seq {
            let child = nested.field(field, ty, &quote::quote!(#selected::#current), &stage, next)?;
            let ordinal = proc_macro2::Literal::usize_unsuffixed(index);
            selects.push(quote::quote!(#current = #ordinal));
            let job = child.ty;
            variants.push(quote::quote!(#current(#input<#job_life #job>)));
            setups.push(child.setup);
            steps.push(child.step);
            releases.push(child.release);
            let ident = &field.ident;
            let [prefix, member] = value::release(
                paths,
                field,
                ty,
                [
                    quote::quote!(unsafe { self.#slot.assume_init_mut() }),
                    quote::quote!(&mut self.#ident),
                ],
                &context,
            );
            partial.push(quote::quote! { if initialized > #index { #prefix } });
            complete.push(member);
        } else {
            variants.push(quote::quote!(#current));
            let value = value::scalar(
                paths,
                field,
                index,
                request,
                quote::quote!(materializer.__context),
            )?;
            steps.push(quote::quote! {
                #stage => {
                    let #slot = match #value {
                        ::core::result::Result::Ok(value) => value,
                        ::core::result::Result::Err(error) => {
                            materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                            return #ns_json::segment::Outcome::Pending(owner);
                        }
                    };
                    materializer.#slot.write(#slot);
                    *phase = #next;
                    let ::core::option::Option::Some(next) = ::core::num::NonZero::new(remaining.get() - 1) else {
                        return #ns_json::segment::Outcome::Pending(owner);
                    };
                    remaining = next;
                }
            });
            releases.push(quote::quote!(#stage => {}));
        }
    }
    let (storage, init, current, reset, poll, release, finish) = if compound {
        (
            quote::quote!(__document: #ns_json::segment::Project<'d, #table, #phase #scope, #selected>,),
            quote::quote!(__document: document.project(#first),),
            quote::quote!(match self.__document.stage() {
                ::core::ops::ControlFlow::Continue(phase) => phase,
                ::core::ops::ControlFlow::Break(field) => return field as ::core::primitive::usize,
            }),
            quote::quote!(self.__document.reset()),
            quote::quote! {
                let (document, phase) = match materializer.__document.parts() {
                    ::core::ops::ControlFlow::Continue(parts) => parts,
                    ::core::ops::ControlFlow::Break(field) => {
                        match materializer.__document.advance(&mut remaining.get()) {
                            ::core::result::Result::Ok(::core::task::Poll::Ready((phase, input))) => match field {
                                #(#setups,)*
                            },
                            ::core::result::Result::Ok(::core::task::Poll::Pending) => {}
                            ::core::result::Result::Err(error) => {
                                materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error.into()));
                            }
                        }
                        return #ns_json::segment::Outcome::Pending(owner);
                    }
                };
            },
            quote::quote!(if let ::core::ops::ControlFlow::Continue((_, phase)) = self.__document.parts()),
            quote::quote!(materializer.__document.reset()),
        )
    } else {
        (
            quote::quote!(__document: #ns_json::segment::Document<'d, #table>, __stage: #phase,),
            quote::quote!(__document: document, __stage: #first,),
            quote::quote!(&self.__stage),
            quote::quote!(self.__stage = #phase::Released),
            quote::quote!(let (document, phase) = (&materializer.__document, &mut materializer.__stage);),
            quote::quote!(let phase = &mut self.__stage;),
            quote::quote!(materializer.__stage = #phase::Released),
        )
    };
    let derive = compound.then(|| quote::quote!(#[derive(::core::default::Default)]));
    let default = compound.then(|| quote::quote!(#[default]));
    let tags = compound.then(|| {
        quote::quote! {
            #[derive(::core::clone::Clone, ::core::marker::Copy)]
            enum #selected {
                #(#selects,)*
            }

            impl ::core::convert::From<#selected> for ::core::primitive::usize {
                fn from(field: #selected) -> Self {
                    field as Self
                }
            }
        }
    });
    Ok(quote::quote! {
        #derive
        enum #phase #scope {
            #(#variants,)*
            Done,
            #default Released,
        }

        #worker

        #tags

        #[doc(hidden)]
        pub struct #state #lives {
            __context: #context,
            #storage
            __error: ::core::option::Option<::core::result::Result<(), #ns_json::parsing::Error<'d>>>,
            #(#slots: ::core::mem::MaybeUninit<#stored>,)*
        }

        impl #lives #state #lives {
            fn initialized(&self) -> ::core::primitive::usize {
                match #current {
                    #(#patterns => #indices,)*
                    #phase::Done => #count,
                    #phase::Released => 0,
                }
            }

            fn discard(&mut self, initialized: ::core::primitive::usize) {
                #reset;
                #(
                    if initialized == #indices { return; }
                    // SAFETY: retirement of the active input precedes destruction of its completed prefix.
                    unsafe { self.#slots.assume_init_drop(); }
                )*
            }
        }

        impl #lives ::core::ops::Drop for #state #lives {
            fn drop(&mut self) {
                self.discard(self.initialized());
            }
        }


        // SAFETY: Pending returns this exact owner. Consuming transitions read
        // only the selected fields and replace their parent before it is observed.
        unsafe impl #lives #ns_json::segment::raw::Materialize<'d, #target> for #state #lives {
            fn step<'out>(
                mut owner: #ns_http::o3::mem::slot::Occupied<'out, Self>,
                budget: ::core::num::NonZero<::core::primitive::usize>,
            ) -> #ns_json::segment::Outcome<'d,
                #ns_http::o3::mem::slot::Occupied<'out, Self>, #target>
            {
                let materializer = owner.get_mut();
                if materializer.__error.is_some() {
                    let mut remaining = budget.get();
                    if #ns_json::segment::raw::Materialize::release(materializer, &mut remaining).is_pending() {
                        return #ns_json::segment::Outcome::Pending(owner);
                    }
                    return match materializer.__error.take() {
                        ::core::option::Option::Some(::core::result::Result::Err(error)) =>
                            #ns_json::segment::Outcome::Failed(error),
                        error => {
                            materializer.__error = error;
                            #ns_json::segment::Outcome::Pending(owner)
                        }
                    };
                }
                let mut remaining = budget;
                loop {
                    #poll
                    #address
                    match phase {
                        #(#steps,)*
                        #phase::Done => {
                            let mut next = remaining.get();
                            if materializer.__document.retire(&mut next).is_pending() {
                                return #ns_json::segment::Outcome::Pending(owner);
                            }
                            #finish;
                            // SAFETY: Done followed the final successful field write. The
                            // Released phase disarms field destruction before the transfer.
                            return #ns_json::segment::Outcome::Ready(#value {
                                #(#names: unsafe { materializer.#slots.assume_init_read() },)* #marker
                            });
                        }
                        #phase::Released => return #ns_json::segment::Outcome::Pending(owner),
                    }
                }
            }

            fn release(
                &mut self,
                budget: &mut ::core::primitive::usize,
            ) -> ::core::task::Poll<()> {
                self.__error.get_or_insert(::core::result::Result::Ok(()));
                #release {
                    match phase {
                        #(#releases,)*
                        #phase::Done => {}
                        #phase::Released => return ::core::task::Poll::Ready(()),
                    }
                }
                if self.__document.retire(budget).is_pending() {
                    return ::core::task::Poll::Pending;
                }
                let initialized = self.initialized();
                #(#partial)*
                if *budget == 0 { return ::core::task::Poll::Pending; }
                *budget -= 1;
                self.discard(initialized);
                ::core::task::Poll::Ready(())
            }
        }

        impl #imp #ns_json::segment::Decode<#context> for #target {
            type State<'d> = #state #lives;
            #schema

            fn start<'d>(document: #ns_json::segment::Document<'d, #table>, context: #context) -> Self::State<'d> {
                #state {
                    __context: context,
                    #init
                    __error: ::core::option::Option::None,
                    #(#slots: ::core::mem::MaybeUninit::<#stored>::uninit(),)*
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
