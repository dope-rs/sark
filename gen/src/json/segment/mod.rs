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
    let contract = quote::quote! {
        const ORDER: #ns_json::segment::Order = #order;

        fn fields<'d>() -> &'d [#ns_json::segment::Field<'d>] {
            FIELDS
        }
    };
    let owned = emit(paths, name, fields, &contract, None, imports)?;
    let request = emit(paths, &scoped, fields, &contract, Some(marker), imports)?;
    Ok(quote::quote! {
        use super::{#name, #scoped};
        const FIELDS: &[#ns_json::segment::Field<'_>] = &[#(#schema,)*];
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
    let Some(field) = fields.first() else {
        return Ok(quote::quote! {
            impl #imp #ns_json::segment::Decode<#context> for #target {
                type State<'d> = #ns_json::segment::Ready<'d, Self>;

                #schema

                fn start<'d>(
                    document: #ns_json::segment::Document<'d>,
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
    let compound = fields
        .iter()
        .any(|field| field.mode.nested || field.mode.seq);
    let admitted = fields
        .iter()
        .any(|field| field.mode.nested && !field.mode.seq);
    let rejected = admitted.then(|| {
        quote::quote! {
            Admitted(#ns_json::segment::Document<'d>, #ns_json::segment::Admitted<'d>),
        }
    });
    let worker = compound.then(|| {
        quote::quote! {
            enum #input<'d, W> {
                Document(#ns_json::segment::Document<'d>),
                Project(#ns_json::segment::Project<'d>),
                Worker(#ns_json::segment::Document<'d>, W),
                #rejected
                Released,
            }
        }
    });
    let phases = (0..fields.len())
        .map(|index| quote::format_ident!("Field{index}"))
        .collect::<Vec<_>>();
    let first = quote::format_ident!("Field0");
    let start = if field.mode.nested || field.mode.seq {
        quote::quote!(#phase::#first(#input::Document(document)))
    } else {
        quote::quote!(#phase::#first(document))
    };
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
    let scope = if compound {
        lives.clone()
    } else {
        quote::quote!(<'d>)
    };
    let slots = fields.iter().map(|f| &f.bind).collect::<Vec<_>>();
    let names = fields.iter().map(|f| &f.ident);
    let indices = (0..fields.len()).collect::<Vec<_>>();
    let count = fields.len();
    let mut variants = Vec::with_capacity(count);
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
    let mut tail = phases.iter().zip(fields).skip(1);
    for (index, ((field, ty), current)) in fields.iter().zip(&stored).zip(&phases).enumerate() {
        let stage = quote::quote!(#phase::#current);
        let next = match tail.next() {
            Some((next, field)) if field.mode.nested || field.mode.seq => {
                quote::quote!(#phase::#next(#input::Document(document)))
            }
            Some((next, _)) => quote::quote!(#phase::#next(document)),
            None => quote::quote!(#phase::Done(document.release())),
        };
        let slot = &field.bind;
        if field.mode.nested || field.mode.seq {
            let child = nested.field(field, ty, index, &stage, &next)?;
            let job = child.ty;
            variants.push(quote::quote!(#current(#input<'d,#job>)));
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
            variants.push(quote::quote!(#current(#ns_json::segment::Document<'d>)));
            let value = value::scalar(
                paths,
                field,
                index,
                request,
                quote::quote!(materializer.__context),
            )?;
            steps.push(quote::quote! {
                #stage(document) => {
                    let #slot = match #value {
                        ::core::result::Result::Ok(value) => value,
                        ::core::result::Result::Err(error) => {
                            materializer.__error = ::core::option::Option::Some(::core::result::Result::Err(error));
                            return #ns_json::segment::Outcome::Pending(owner);
                        }
                    };
                    materializer.#slot.write(#slot);
                    let document = unsafe { ::core::ptr::read(document) };
                    unsafe { ::core::ptr::write(phase_ptr, #next); }
                    let ::core::option::Option::Some(next) = ::core::num::NonZero::new(remaining.get() - 1) else {
                        return #ns_json::segment::Outcome::Pending(owner);
                    };
                    remaining = next;
                }
            });
            releases.push(quote::quote! {
                #stage(document) => {
                    if document.retire(budget).is_pending() {
                        return ::core::task::Poll::Pending;
                    }
                }
            });
        }
    }
    Ok(quote::quote! {
        enum #phase #scope {
            #(#variants,)*
            Done(#ns_json::segment::Release<'d>),
            Released,
        }

        #worker

        #[doc(hidden)]
        pub struct #state #lives {
            __context: #context,
            __stage: #phase #scope,
            __error: ::core::option::Option<::core::result::Result<(), #ns_json::parsing::Error<'d>>>,
            #(#slots: ::core::mem::MaybeUninit<#stored>,)*
        }

        impl #lives #state #lives {
            fn initialized(&self) -> ::core::primitive::usize {
                match &self.__stage {
                    #(#phase::#phases(_) => #indices,)*
                    #phase::Done(_) => #count,
                    #phase::Released => 0,
                }
            }

            fn discard(&mut self, initialized: ::core::primitive::usize) {
                self.__stage = #phase::Released;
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
                    let phase_ptr = ::core::ptr::addr_of_mut!(materializer.__stage);
                    match &mut materializer.__stage {
                        #(#steps,)*
                        #phase::Done(release) => {
                            let mut next = remaining.get();
                            if release.retire(&mut next).is_pending() {
                                return #ns_json::segment::Outcome::Pending(owner);
                            }
                            materializer.__stage = #phase::Released;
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
                match &mut self.__stage {
                    #(#releases,)*
                    #phase::Done(release) => {
                        if release.retire(budget).is_pending() {
                            return ::core::task::Poll::Pending;
                        }
                    }
                    #phase::Released => return ::core::task::Poll::Ready(()),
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

            fn start<'d>(document: #ns_json::segment::Document<'d>, context: #context) -> Self::State<'d> {
                #state {
                    __context: context,
                    __stage: #start,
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
