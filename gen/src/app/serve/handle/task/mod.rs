use crate::{
    app::serve::{
        duplex::Connect,
        handle::{self, decode, dispatch, tasks},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) mod body;
pub(super) use body::Body;
mod finish;
mod open;
mod route;

/// Emits the complete protocol-neutral handle surface directly. H1 state is
/// intentionally absent from the signature, so task expansion cannot reach
/// listener, continuation, or sequential-lifecycle generation.
pub(super) fn build(
    paths: &Paths,
    ctx: &handle::Context<'_, '_, '_>,
    disp: &dispatch::Dispatch,
    decode: &decode::Decode,
    tasks: &tasks::Tasks,
    body: &Body,
) -> proc_macro2::TokenStream {
    let [f_core, f_tasks] = ["core", "tasks"].map(local);
    let symbols = &ctx.plan.spec.state_generics;
    let n_body = symbols.local("__body");
    let [n_driver, n_error] = symbols.locals(["__driver", "__error"]);
    let [n_hand, n_owner] = symbols.locals(["__handoff", "__owner"]);
    let [n_parent, n_prep] = symbols.locals(["__parent", "__prepared"]);
    let [n_req, n_scope] = symbols.locals(["__request", "__scope"]);
    let [n_target, n_task] = symbols.locals(["__target", "__task"]);
    let [n_work, v_error] = symbols.locals(["__work", "error"]);
    let [n_make] = symbols.locals(["__emit"]);
    let l_turn = ctx.plan.spec.state_generics.lifetime("__turn");
    let [g_b, g_h, g_e] = ctx.plan.spec.state_generics.idents(["__B", "__H", "__E"]);
    let g_brand = ctx.plan.spec.state_generics.lifetime("brand");
    let [g_target, g_id] = ctx.plan.spec.state_generics.idents(["__C", "__ID"]);
    use quote::quote;

    let ns_core = &paths.core;
    let ns_fiber = &paths.fiber;
    let ns_http = &paths.http;

    let spec = ctx.plan.spec;
    let task = &ctx.exec.fiber;
    let name = &ctx.name;
    let base = &disp.shape.base_bounds;
    let def = &disp.shape.generic_def;
    let pdef = &disp.shape.protocol_generic_def;
    let args = &disp.shape.generic_use;
    let mux = &disp.shape.multiplexed_generic_use;
    let opens = open::generate(paths, ctx, &decode.prepared_ident);
    let route = route::generate(paths, ctx, &decode.prepared_ident);
    let bdef = &body.definition;
    let body_runtime = &body.runtime;
    let duplex = &ctx.plan.duplex;
    let raw = duplex.ty(paths, true);
    let ext = match duplex.connect() {
        Connect::Enabled => quote!(#ns_http::field::metadata::block::Connect::Enabled),
        Connect::Disabled => quote!(#ns_http::field::metadata::block::Connect::Disabled),
    };
    let never = quote!(::core::convert::Infallible);
    let drive = &tasks.drive_body;
    let consume = &tasks.consume_body;
    let resume = &tasks.resume_body;
    let work = &tasks.task_work_body;
    let probe = &tasks.try_wake_body;
    let cancel = &tasks.cancel_one_body;
    let fibers = !ctx.exec.fibers().is_empty();
    let fixed_fibers: Vec<_> = ctx
        .exec
        .fibers()
        .iter()
        .copied()
        .filter(|(_, fiber)| !fiber.stream)
        .collect();
    let ident = quote::format_ident!("__{}Fixed", spec.name);
    let (fixed_def, fixed) = finish::define(paths, spec, &fixed_fibers, &ident);
    let make = if fibers { quote!(#n_make) } else { quote!(_) };
    let failure = if fibers {
        quote!(#ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Error<#g_target>)
    } else {
        quote!(#never)
    };
    let reject = if fibers {
        quote! {
            match #n_error {
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Error::Task(
                    #ns_fiber::dope::core::driver::schedule::ready::task::Error::Capacity { .. },
                ) => #ns_core::route::Reject::Unavailable,
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Error::Task(
                    #ns_fiber::dope::core::driver::schedule::ready::task::Error::ParentStale
                    | #ns_fiber::dope::core::driver::schedule::ready::task::Error::WakeHopCeiling { .. },
                )
                | #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Error::Owner(
                    #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::OwnerError::Foreign { .. }
                    | #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::OwnerError::Stale { .. },
                ) => #ns_core::route::Reject::Internal,
            }
        }
    } else {
        quote!(match *#n_error {})
    };
    let decoder = decode.implement(paths, def, quote!(#name #args where #base));
    let [reg, retire] = [quote!(register), quote!(try_retire)].map(|method| {
        if fibers {
            quote! {
                self.project_ref()
                    .#f_core
                    .project_ref()
                    .#f_tasks
                    .as_pin_ref()
                    .owners()
                    .#method(#n_owner)
                    .map_err(|#v_error| #v_error.cause())
            }
        } else {
            quote!(::core::result::Result::Ok(()))
        }
    });
    let (own, ret) = if fibers {
        (
            quote!(#ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::OwnerCause),
            quote!(#ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::RetireCause),
        )
    } else {
        (
            quote!(::core::convert::Infallible),
            quote!(::core::convert::Infallible),
        )
    };
    let (sarg, warg, darg, harg, oarg) = if fibers {
        (
            quote!(#n_scope),
            quote!(#n_work),
            quote!(#n_driver),
            quote!(#n_hand),
            quote!(#n_owner),
        )
    } else {
        (quote!(_), quote!(_), quote!(_), quote!(_), quote!(_))
    };
    quote! {
        #fixed_def
        #bdef
        #decoder

        impl #def #ns_core::duplex::Application<'d> for #name #args
        where
            #base
        {
            type Duplex = #raw;
            const CONNECT: #ns_http::field::metadata::block::Connect = #ext;

            #[inline(always)]
            fn try_open<#g_b>(
                &self,
                #n_req: #ns_core::decode::request::Admitted<
                    #ns_core::decode::exec::Duplex,
                    Self::Prepared,
                    #g_b,
                >,
            ) -> ::core::result::Result<
                (Self::Duplex, #g_b),
                (
                    #ns_core::duplex::OpenError<Self::Error<'d>>,
                    #g_b,
                ),
            > {
                #n_req.build(|#n_prep| match #n_prep {
                    #( #opens, )*
                })
            }
        }

        impl #pdef #ns_core::manifold::task::app::Runtime<'d>
            for #name #mux
        where
            #base
        {
            type Task = #task<#g_brand, 'd, #g_id>;
            type Fixed = #fixed;
            type Target = #g_target;
            type Admission = #failure;
            type OwnerCause = #own;
            type RetireCause = #ret;

            #body_runtime



            fn rejection(
                #n_error: &#ns_core::manifold::task::Error<Self::Admission>,
            ) -> #ns_core::route::Reject {
                match #n_error {
                    #ns_core::manifold::task::Error::Admission(#n_error) => { #reject }
                    #ns_core::manifold::task::Error::Sequence(_) => {
                        #ns_core::route::Reject::Unavailable
                    }
                    #ns_core::manifold::task::Error::Unsupported => {
                        #ns_core::route::Reject::Internal
                    }
                }
            }

            fn register(
                self: ::core::pin::Pin<&Self>,
                #oarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Owner<
                    Self::Target,
                >,
            ) -> ::core::result::Result<(), Self::OwnerCause> {
                #reg
            }

            fn try_retire(
                self: ::core::pin::Pin<&Self>,
                #oarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Owner<
                    Self::Target,
                >,
            ) -> ::core::result::Result<(), Self::RetireCause> {
                #retire
            }

            fn try_dispatch(
                self: ::core::pin::Pin<&mut Self>,
                #n_req: #ns_core::decode::request::Admitted<
                    #ns_core::decode::exec::Task,
                    Self::Prepared,
                    #ns_core::body::Body<
                        #ns_http::o3::buffer::segments::Shape<#ns_http::o3::buffer::resident::Shared<'d>>,
                    >,
                >,
                #n_target: Self::Target,
                #n_owner: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Owner<
                    Self::Target,
                >,
                #n_parent: #ns_fiber::dope::core::driver::schedule::ready::Target<'d>,
            ) -> ::core::result::Result<
                Self::Task,
                #ns_core::manifold::task::Error<Self::Admission>,
            > {
                let (#n_prep, #n_body) = #n_req.into_parts();
                let #n_parent = #ns_fiber::context::wake::RootWaker::from(#n_parent);
                #route
            }





            fn drive<
                #l_turn,
                #g_h: #ns_core::manifold::task::app::Handoff<
                    'd,
                    Self::Target,
                    Self::Fixed,
                >
            >(
                self: ::core::pin::Pin<&mut Self>,
                #sarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Scope<
                    Self::Target,
                >,
                #warg: #ns_fiber::dope::core::driver::schedule::app::Work<#l_turn, 'd>,
                #darg: &mut #ns_fiber::dope::core::driver::Context<'_, 'd>,
                #harg: #g_h,
            ) -> #ns_core::manifold::task::app::Turn<#l_turn, 'd, #g_h::Ready> {
                #drive
            }

            fn consume<#g_e: #ns_core::manifold::task::response::Destination<'d>>(
                self: ::core::pin::Pin<&mut Self>,
                #n_task: &Self::Task,
                #make: #g_e,
            ) -> #ns_core::manifold::task::response::Access<#g_e::Done> {
                #consume
            }

            fn resume(
                self: ::core::pin::Pin<&mut Self>,
                #n_task: &Self::Task,
            ) -> #ns_core::manifold::task::response::Access<()> {
                #resume
            }

            fn has_work(
                self: ::core::pin::Pin<&Self>,
                #sarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Scope<
                    Self::Target,
                >,
            ) -> ::core::primitive::bool {
                #work
            }

            fn try_wake(
                self: ::core::pin::Pin<&mut Self>,
                #sarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Scope<
                    Self::Target,
                >,
            ) -> #ns_core::manifold::task::app::Wake {
                #probe
            }

            fn cancel(
                self: ::core::pin::Pin<&mut Self>,
                #n_task: Self::Task,
            ) {
                #cancel
            }
        }
    }
}
