use crate::{
    json::{field, plan, scalar},
    macros::tokens,
    runtime::paths::Paths,
    types,
};

pub(super) mod task;

pub(super) fn decode(
    paths: &Paths,
    name: &syn::Ident,
    vis: &syn::Visibility,
    fields: &[plan::JsonField],
    order: proc_macro2::TokenStream,
    schema: Vec<proc_macro2::TokenStream>,
    marker: &syn::Ident,
) -> syn::Result<proc_macro2::TokenStream> {
    let owned = emit(paths, name, vis, fields, &order, &schema, None)?;
    let request = emit(paths, name, vis, fields, &order, &schema, Some(marker))?;
    Ok(quote::quote!(#owned #request))
}

fn emit(
    paths: &Paths,
    name: &syn::Ident,
    vis: &syn::Visibility,
    fields: &[plan::JsonField],
    order: &proc_macro2::TokenStream,
    schema: &[proc_macro2::TokenStream],
    marker: Option<&syn::Ident>,
) -> syn::Result<proc_macro2::TokenStream> {
    let ns_json = &paths.json;
    let ns_http = &paths.http;
    let [v_doc, v_ctx, v_budget] = ["__document", "__context", "__budget"].map(tokens::local);
    let [v_left, v_prefix, v_state] = ["__remaining", "__prefix", "__state"].map(tokens::local);
    let [v_proj, v_worker, v_input] = ["__project", "__worker", "__input"].map(tokens::local);
    let [v_next, v_rel, v_error] = ["__next", "__release", "__error"].map(tokens::local);
    let [v_owner, v_current, v_phase_ptr, v_input_ptr, v_child] = [
        "__owner", "__materializer", "__phase_ptr", "__input_ptr", "__child",
    ].map(tokens::local);
    let request = marker.is_some();
    let value = if request {
        quote::format_ident!("{}Scoped", name)
    } else {
        name.clone()
    };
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
                type State<'d> = #ns_json::segment::Ready<'d, Self>;

                const ORDER: #ns_json::segment::Order = #order;

                fn fields<'d>() -> &'d [#ns_json::segment::Field<'d>] {
                    const FIELDS: &[#ns_json::segment::Field<'_>] = &[#(#schema,)*];
                    FIELDS
                }

                fn start<'d>(
                    #v_doc: #ns_json::segment::Document<'d>,
                    #v_ctx: #context,
                ) -> Self::State<'d> {
                    #ns_json::segment::Ready::new(
                        Self { #marker },
                        #v_doc,
                    )
                }

                fn release(
                    &mut self,
                    #v_budget: &mut ::core::primitive::usize,
                ) -> ::core::task::Poll<()> {
                    ::core::task::Poll::Ready(())
                }
            }
        });
    }

    let state = quote::format_ident!("__{}SegmentedState", value);
    let phase = quote::format_ident!("__{}SegmentedPhase", value);
    let input = quote::format_ident!("__{}SegmentedInput", value);
    let compound = fields
        .iter()
        .any(|field| field.mode.nested || field.mode.seq);
    let admitted = fields
        .iter()
        .any(|field| field.mode.nested && !field.mode.seq);
    let admitted_variant = admitted.then(|| {
        quote::quote! {
            Admitted(#ns_json::segment::Document<'d>, #ns_json::segment::Admitted<'d>),
        }
    });
    let released_pattern = if admitted {
        quote::quote!(#v_state @ (#input::Released | #input::Admitted(..)))
    } else {
        quote::quote!(#v_state @ #input::Released)
    };
    let admitted_release = admitted.then(|| {
        quote::quote! {
            #input::Admitted(#v_doc, #v_input) => {
                if #v_input.release(#v_budget).is_pending()
                    || #v_doc.retire(#v_budget).is_pending()
                {
                    return ::core::task::Poll::Pending;
                }
            }
        }
    });
    let worker = compound.then(|| {
        quote::quote! {
            enum #input<'d, W> {
                Document(#ns_json::segment::Document<'d>),
                Project(#ns_json::segment::Project<'d>),
                Worker(#ns_json::segment::Document<'d>, W),
                #admitted_variant
                Released,
            }
        }
    });
    let phases = (0..fields.len())
        .map(|index| quote::format_ident!("Field{index}"))
        .collect::<Vec<_>>();
    let first = phases.first().ok_or_else(|| {
        syn::Error::new_spanned(name, "segmented state requires one materialized field")
    })?;
    let start = if fields[0].mode.nested || fields[0].mode.seq {
        quote::quote!(#phase::#first { input: #input::Document(#v_doc), prefix: () })
    } else {
        quote::quote!(#phase::#first { input: #v_doc, prefix: () })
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
            field::proof_type(paths, &ty, field.mode)
        })
        .collect::<syn::Result<Vec<_>>>()?;
    let scope = if compound
        || stored.iter().any(|ty| {
            types::Lifetimes::new(ty)
                .named()
                .iter()
                .any(|lifetime| lifetime.ident == "req")
        }) {
        lives.clone()
    } else {
        quote::quote!(<'d>)
    };
    let slots = fields.iter().map(|field| &field.bind).collect::<Vec<_>>();
    let finals = fields.iter().map(|field| {
        let ident = &field.ident;
        let slot = &field.bind;
        quote::quote!(#ident: #slot)
    });

    let mut variants = Vec::with_capacity(fields.len());
    let mut steps = Vec::with_capacity(fields.len());
    let mut releases = Vec::with_capacity(fields.len());
    let mut prefix_releases = Vec::new();
    let mut field_releases = Vec::new();
    for (index, field) in fields.iter().enumerate() {
        let current = &phases[index];
        let stage = quote::quote!(#phase::#current);
        let prefix = &stored[..index];
        let kept = &slots[..index];
        let values = &slots[..=index];
        let next = match phases.get(index + 1) {
            Some(next) if fields[index + 1].mode.nested || fields[index + 1].mode.seq => {
                quote::quote!(#phase::#next { input: #input::Document(#v_doc), prefix: (#(#values,)*) })
            }
            Some(next) => {
                quote::quote!(#phase::#next { input: #v_doc, prefix: (#(#values,)*) })
            }
            None => {
                quote::quote!(#phase::Done { input: #v_doc.release(), prefix: (#(#values,)*) })
            }
        };
        let next = quote::quote!({
            let (#(#kept,)*) = #v_prefix;
            #next
        });
        let slot = &field.bind;
        let job = if field.mode.seq {
            let elem = types::View::new(&field.ty).vector().ok_or_else(|| {
                syn::Error::new_spanned(&field.ty, "#[field(seq)] requires a Vec<T> field")
            })?;
            Some(if field.mode.nested {
                let ty = if request {
                    quote::quote!(<#elem as #ns_json::segment::IntoRequest>::Request<'req>)
                } else {
                    quote::quote!(#elem)
                };
                (
                    quote::quote!(#ns_json::segment::Nested<'d, #ty, #context>),
                    quote::quote!(#ns_json::segment::Nested::admitted(#v_input, #v_current.__context)),
                )
            } else {
                match scalar::Classified::of(elem)?.scalar {
                    scalar::Scalar::Shared => {
                        let proof = field::proof_name(field.mode);
                        (
                            quote::quote!(#ns_json::segment::frames::Frames<'d, #context, #ns_json::#proof<#ns_json::o3::buffer::storage::Shared>>),
                            quote::quote!(#ns_json::segment::frames::Frames::admitted(#v_input, #v_current.__context)),
                        )
                    }
                    scalar::Scalar::U64
                    | scalar::Scalar::I64
                    | scalar::Scalar::F64
                    | scalar::Scalar::Bool
                    | scalar::Scalar::String
                    | scalar::Scalar::Borrowed
                    | scalar::Scalar::Bytes
                    | scalar::Scalar::Token => {
                        return Err(syn::Error::new_spanned(
                            elem,
                            "unsupported JSON sequence field type",
                        ));
                    }
                }
            })
        } else if field.mode.nested {
            let ty = &field.ty;
            let ty = if request {
                quote::quote!(<#ty as #ns_json::segment::IntoRequest>::Request<'req>)
            } else {
                quote::quote!(#ty)
            };
            Some((
                quote::quote!(::std::boxed::Box<#ns_json::segment::Decoder<'d, #ty, #context>>),
                quote::quote!(#ns_json::segment::Decoder::try_admitted(&mut #v_input, #v_current.__context)),
            ))
        } else {
            None
        };
        if let Some((job_ty, job_new)) = job {
            variants.push(
                quote::quote!(#current { input: #input<'d, #job_ty>, prefix: (#(#prefix,)*) }),
            );
            let name = &field.name;
            let mutable = (!field.mode.seq).then(|| quote::quote!(mut));
            let worker_release = if field.mode.seq {
                quote::quote!(#ns_json::segment::Materialize::release(#v_worker, #v_budget))
            } else {
                quote::quote!(#v_worker.release(#v_budget))
            };
            let complete = quote::quote! {
                let #v_doc = unsafe { ::core::ptr::read(#v_doc) };
                let #v_prefix = unsafe { ::core::ptr::read(#v_prefix) };
                unsafe { ::core::ptr::write(#v_phase_ptr, #next); }
            };
            let poll = if field.mode.seq {
                quote::quote! {
                    let #v_child = unsafe {
                        #ns_http::o3::mem::slot::raw::Vacant::new(&mut *
                            ::core::ptr::from_mut(#v_worker).cast::<::core::mem::MaybeUninit<#job_ty>>()
                        ).assume_init()
                    };
                    match #ns_json::segment::Materialize::step(#v_child, #v_left) {
                        #ns_json::segment::Outcome::Ready(#slot) => { #complete }
                        #ns_json::segment::Outcome::Pending(#v_child) => {
                            ::core::mem::drop(#v_child.into_uninit());
                        }
                        #ns_json::segment::Outcome::Failed(#v_error) => {
                            let #v_doc = unsafe { ::core::ptr::read(#v_doc) };
                            unsafe { ::core::ptr::write(#v_input_ptr, #input::Document(#v_doc)); }
                            #v_current.__error = ::core::option::Option::Some(::core::result::Result::Err(#v_error));
                        }
                    }
                }
            } else {
                quote::quote! {
                    match #v_worker.poll(#v_left, ::core::ops::ControlFlow::Break(())) {
                        ::core::task::Poll::Ready(::core::result::Result::Ok(
                            ::core::ops::ControlFlow::Break(((), #slot)),
                        )) => {
                            let #v_worker = unsafe { ::core::ptr::read(#v_worker) };
                            #complete
                            ::core::mem::drop(#v_worker);
                        }
                        ::core::task::Poll::Pending => {}
                        ::core::task::Poll::Ready(::core::result::Result::Ok(
                            ::core::ops::ControlFlow::Continue(#v_error),
                        )) => match #v_error {},
                        ::core::task::Poll::Ready(::core::result::Result::Err(#v_error)) => {
                            #v_current.__error = ::core::option::Option::Some(::core::result::Result::Err(#v_error));
                        }
                    }
                }
            };
            let job_new = if field.mode.seq {
                job_new
            } else {
                quote::quote! {
                    match #job_new {
                        ::core::result::Result::Ok(#v_worker) => #v_worker,
                        ::core::result::Result::Err(#v_error) => {
                            unsafe { ::core::ptr::write(#v_input_ptr, #input::Admitted(#v_doc, #v_input)); }
                            #v_current.__error = ::core::option::Option::Some(::core::result::Result::Err(#v_error.into()));
                            return #ns_json::segment::Outcome::Pending(#v_owner);
                        }
                    }
                }
            };
            steps.push(quote::quote! {
                #stage { prefix: #v_prefix, input: #v_state } => {
                    let #v_input_ptr = ::core::ptr::from_mut(&mut *#v_state);
                    loop {
                        match #v_state {
                            #input::Worker(#v_doc, #v_worker) => {
                                #poll
                                return #ns_json::segment::Outcome::Pending(#v_owner);
                            }
                            #input::Document(#v_doc) => {
                                match #v_doc.project_at(#index) {
                                    ::core::result::Result::Ok(::core::option::Option::Some(#v_proj)) => {
                                        *#v_state = #input::Project(#v_proj);
                                    }
                                    ::core::result::Result::Ok(::core::option::Option::None) => {
                                        #v_current.__error = ::core::option::Option::Some(::core::result::Result::Err(
                                            #ns_json::parsing::Error::Missing(#name),
                                        ));
                                        return #ns_json::segment::Outcome::Pending(#v_owner);
                                    }
                                    ::core::result::Result::Err(#v_error) => {
                                        #v_current.__error = ::core::option::Option::Some(::core::result::Result::Err(#v_error.into()));
                                        return #ns_json::segment::Outcome::Pending(#v_owner);
                                    }
                                }
                            }
                            #input::Project(#v_proj) => {
                                let #v_child = unsafe {
                                    #ns_http::o3::mem::slot::raw::Vacant::new(&mut *
                                        ::core::ptr::from_mut(#v_proj).cast::<::core::mem::MaybeUninit<#ns_json::segment::Project<'d>>>()
                                    ).assume_init()
                                };
                                match #ns_json::segment::Materialize::step(#v_child, #v_left) {
                                    #ns_json::segment::Outcome::Ready((#v_doc, #mutable #v_input)) => {
                                        let #v_worker = #job_new;
                                        unsafe { ::core::ptr::write(#v_input_ptr, #input::Worker(#v_doc, #v_worker)); }
                                    }
                                    #ns_json::segment::Outcome::Pending(#v_child) => {
                                        ::core::mem::drop(#v_child.into_uninit());
                                    }
                                    #ns_json::segment::Outcome::Failed(#v_error) => {
                                        unsafe { ::core::ptr::write(#v_input_ptr, #input::Released); }
                                        #v_current.__error = ::core::option::Option::Some(::core::result::Result::Err(#v_error));
                                    }
                                }
                                return #ns_json::segment::Outcome::Pending(#v_owner);
                            }
                            #released_pattern => return #ns_json::segment::Outcome::Pending(#v_owner),
                        }
                    }
                }
            });
            releases.push(quote::quote! {
                #stage { input: #v_state, prefix: #v_prefix } => {
                    match #v_state {
                        #input::Document(#v_doc) => {
                            if #v_doc.retire(#v_budget).is_pending() {
                                return ::core::task::Poll::Pending;
                            }
                        }
                        #input::Project(#v_proj) => {
                            if #ns_json::segment::Materialize::release(#v_proj, #v_budget).is_pending() {
                                return ::core::task::Poll::Pending;
                            }
                        }
                        #input::Worker(#v_doc, #v_worker) => {
                            if #worker_release.is_pending() || #v_doc.retire(#v_budget).is_pending() {
                                return ::core::task::Poll::Pending;
                            }
                        }
                        #admitted_release
                        #input::Released => {}
                    }
                    #(#prefix_releases)*
                }
            });
            let index = syn::Index::from(index);
            let ident = &field.ident;
            let [prefix, member] = release_values(
                paths,
                field,
                [quote::quote!(#v_prefix.#index), quote::quote!(self.#ident)],
                request,
                &context,
            );
            prefix_releases.push(prefix);
            field_releases.push(member);
        } else {
            variants.push(quote::quote!(#current { input: #ns_json::segment::Document<'d>, prefix: (#(#prefix,)*) }));
            let value = scalar_value(paths, field, index, request, quote::quote!(#v_current.__context))?;
            steps.push(quote::quote! {
                #stage { prefix: #v_prefix, input: #v_doc } => {
                    let #slot = match (|| -> ::core::result::Result<_, #ns_json::parsing::Error<'d>> {
                        ::core::result::Result::Ok(#value)
                    })() {
                        ::core::result::Result::Ok(#slot) => #slot,
                        ::core::result::Result::Err(#v_error) => {
                            #v_current.__error = ::core::option::Option::Some(::core::result::Result::Err(#v_error));
                            return #ns_json::segment::Outcome::Pending(#v_owner);
                        }
                    };
                    let #v_doc = unsafe { ::core::ptr::read(#v_doc) };
                    let #v_prefix = unsafe { ::core::ptr::read(#v_prefix) };
                    unsafe { ::core::ptr::write(#v_phase_ptr, #next); }
                    let ::core::option::Option::Some(#v_next) = ::core::num::NonZero::new(#v_left.get() - 1) else {
                        return #ns_json::segment::Outcome::Pending(#v_owner);
                    };
                    #v_left = #v_next;
                }
            });
            releases.push(quote::quote! {
                #stage { input: #v_doc, prefix: #v_prefix } => {
                    if #v_doc.retire(#v_budget).is_pending() {
                        return ::core::task::Poll::Pending;
                    }
                    #(#prefix_releases)*
                }
            });
        }
    }
    Ok(quote::quote! {
        enum #phase #scope {
            #(#variants,)*
            Done { input: #ns_json::segment::Release<'d>, prefix: (#(#stored,)*) },
            Released,
        }

        #worker

        #[doc(hidden)]
        #vis struct #state #lives {
            __context: #context,
            __stage: #phase #scope,
            __error: ::core::option::Option<::core::result::Result<(), #ns_json::parsing::Error<'d>>>,
        }

        // SAFETY: Pending returns this exact owner. Consuming transitions read
        // only the selected fields and replace their parent before it is observed.
        unsafe impl #lives #ns_json::segment::Materialize<'d, #target> for #state #lives {
            fn step<'out>(
                mut #v_owner: #ns_http::o3::mem::slot::Occupied<'out, Self>,
                #v_budget: ::core::num::NonZero<::core::primitive::usize>,
            ) -> #ns_json::segment::Outcome<'d,
                #ns_http::o3::mem::slot::Occupied<'out, Self>, #target>
            {
                let #v_current = #v_owner.get_mut();
                if #v_current.__error.is_some() {
                    let mut #v_left = #v_budget.get();
                    if #ns_json::segment::Materialize::release(#v_current, &mut #v_left).is_pending() {
                        return #ns_json::segment::Outcome::Pending(#v_owner);
                    }
                    return match #v_current.__error.take() {
                        ::core::option::Option::Some(::core::result::Result::Err(#v_error)) =>
                            #ns_json::segment::Outcome::Failed(#v_error),
                        #v_error => {
                            #v_current.__error = #v_error;
                            #ns_json::segment::Outcome::Pending(#v_owner)
                        }
                    };
                }
                let mut #v_left = #v_budget;
                loop {
                    let #v_phase_ptr = ::core::ptr::addr_of_mut!(#v_current.__stage);
                    match &mut #v_current.__stage {
                        #(#steps,)*
                        #phase::Done { prefix: #v_prefix, input: #v_rel } => {
                            let mut #v_next = #v_left.get();
                            if #v_rel.retire(&mut #v_next).is_pending() {
                                return #ns_json::segment::Outcome::Pending(#v_owner);
                            }
                            // Release finishes before the completed value is exposed.
                            unsafe { ::core::ptr::drop_in_place(#v_rel); }
                            let (#(#slots,)*) = unsafe { ::core::ptr::read(#v_prefix) };
                            unsafe { ::core::ptr::write(#v_phase_ptr, #phase::Released); }
                            return #ns_json::segment::Outcome::Ready(
                                #value { #(#finals,)* #marker }
                            );
                        }
                        #phase::Released => return #ns_json::segment::Outcome::Pending(#v_owner),
                    }
                }
            }

            fn release(
                &mut self,
                #v_budget: &mut ::core::primitive::usize,
            ) -> ::core::task::Poll<()> {
                self.__error.get_or_insert(::core::result::Result::Ok(()));
                match &mut self.__stage {
                    #(#releases,)*
                    #phase::Done { input: #v_rel, prefix: #v_prefix } => {
                        if #v_rel.retire(#v_budget).is_pending() {
                            return ::core::task::Poll::Pending;
                        }
                        #(#prefix_releases)*
                    }
                    #phase::Released => return ::core::task::Poll::Ready(()),
                }
                if *#v_budget == 0 {
                    return ::core::task::Poll::Pending;
                }
                *#v_budget -= 1;
                self.__stage = #phase::Released;
                ::core::task::Poll::Ready(())
            }
        }

        impl #imp #ns_json::segment::Decode<#context> for #target {
            type State<'d> = #state #lives;

            const ORDER: #ns_json::segment::Order = #order;

            fn fields<'d>() -> &'d [#ns_json::segment::Field<'d>] {
                const FIELDS: &[#ns_json::segment::Field<'_>] = &[#(#schema,)*];
                FIELDS
            }

            fn start<'d>(
                #v_doc: #ns_json::segment::Document<'d>,
                #v_ctx: #context,
            ) -> Self::State<'d> {
                #state {
                    __context: #v_ctx,
                    __stage: #start,
                    __error: ::core::option::Option::None,
                }
            }

            fn release(
                &mut self,
                #v_budget: &mut ::core::primitive::usize,
            ) -> ::core::task::Poll<()> {
                #(#field_releases)*
                ::core::task::Poll::Ready(())
            }
        }
    })
}

fn release_values(
    paths: &Paths,
    field: &plan::JsonField,
    values: [proc_macro2::TokenStream; 2],
    request: bool,
    context: &proc_macro2::TokenStream,
) -> [proc_macro2::TokenStream; 2] {
    let ns_json = &paths.json;
    let [v_budget, v_values] = ["__budget", "__values"].map(tokens::local);
    if field.mode.seq && !field.mode.nested {
        return values.map(|value| {
            quote::quote! {
                {
                    let #v_values = &mut #value;
                    while !#v_values.is_empty() {
                        if *#v_budget == 0 {
                            return ::core::task::Poll::Pending;
                        }
                        *#v_budget -= 1;
                        #v_values.truncate(#v_values.len() - 1);
                    }
                }
            }
        });
    }
    let release = if field.mode.seq {
        quote::quote!(#ns_json::segment::release::<_, #context>)
    } else {
        let ty = &field.ty;
        if request {
            quote::quote!(<<#ty as #ns_json::segment::IntoRequest>::Request<'req> as #ns_json::segment::Decode<#context>>::release)
        } else {
            quote::quote!(<#ty as #ns_json::segment::Decode<#context>>::release)
        }
    };
    values.map(|value| {
        quote::quote! {
            if #release(&mut #value, #v_budget).is_pending() {
                return ::core::task::Poll::Pending;
            }
        }
    })
}

fn scalar_value(
    paths: &Paths,
    field: &plan::JsonField,
    index: usize,
    request: bool,
    context: proc_macro2::TokenStream,
) -> syn::Result<proc_macro2::TokenStream> {
    let ns_json = &paths.json;
    let [v_doc, v_value] = ["__document", "__value"].map(tokens::local);
    let name = &field.name;
    let class = scalar::Classified::of(&field.ty)?;
    let decode = match class.scalar {
        scalar::Scalar::U64 => quote::quote!(#v_value.u64()?),
        scalar::Scalar::I64 => quote::quote!(#v_value.i64()?),
        scalar::Scalar::Bool => quote::quote!(#v_value.boolean()?),
        scalar::Scalar::Shared => {
            if field.mode.raw {
                quote::quote!(#v_value.raw()?)
            } else if field.mode.plain {
                quote::quote!(#v_value.plain()?)
            } else {
                quote::quote!(#v_value.frame()?)
            }
        }
        scalar::Scalar::Token => {
            if field.mode.plain && !field.mode.raw {
                quote::quote!(#v_value.inline_plain()?)
            } else {
                quote::quote!(#v_value.inline_raw()?)
            }
        }
        scalar::Scalar::F64
        | scalar::Scalar::String
        | scalar::Scalar::Borrowed
        | scalar::Scalar::Bytes => {
            return Err(syn::Error::new_spanned(
                &field.ty,
                "unsupported segmented JSON field type",
            ));
        }
    };
    let decode =
        if matches!(class.scalar, scalar::Scalar::Token) && !field.mode.raw && !field.mode.plain {
            quote::quote!((#decode).into())
        } else {
            decode
        };
    let decode = if request && matches!(class.scalar, scalar::Scalar::Shared) {
        quote::quote!((#decode).into_request(#context))
    } else {
        decode
    };
    let value = if class.optional {
        quote::quote! {
            match #v_doc.field(#index)? {
                ::core::option::Option::Some(#v_value) if !#v_value.is_null() => {
                    ::core::option::Option::Some(#decode)
                }
                ::core::option::Option::Some(_)
                | ::core::option::Option::None => ::core::option::Option::None,
            }
        }
    } else {
        quote::quote! {
            let #v_value = #v_doc.field(#index)?.ok_or(
                #ns_json::parsing::Error::Missing(#name),
            )?;
            #decode
        }
    };
    Ok(quote::quote!({ #value }))
}
