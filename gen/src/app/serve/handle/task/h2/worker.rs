use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{
        flat,
        handle::{self, decode, dispatch, head, task::{body::Body, h2}, tasks::h2::emit},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(in crate::app::serve::handle::task) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    dispatch: &dispatch::Dispatch,
    parser: &head::Head,
    body: &Body,
    h2_queue: &flat::Flat,
) -> syn::Result<TokenStream> {
    let Some(h2) = paths.h2() else {
        return Ok(TokenStream::new());
    };
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let name = &context.name;
    let core_id = &context.core_ident;
    let shape = &dispatch.shape;
    let bounds = &shape.base_bounds;
    let env = names.lifetime("env");
    let brand = names.lifetime("brand");
    let full = &context.exec.fiber;
    let [id, wire, mode, report, fields] = names.idents(["__ID", "__W", "__M", "__P", "__F"]);
    let turn = names.lifetime("__turn");
    let [native, driver, requests, registry, index, limits] = names.locals([
        "__native", "__driver", "__requests", "__registry", "__index", "__limits",
    ]);
    let mutable = context.exec.queued().next().is_some().then(|| quote!(mut));
    let (task_b, prod_b) = context.exec.task_bounds(
        paths,
        context.plan.spec,
        &quote!(::core::convert::Infallible),
        &quote!(::core::convert::Infallible),
    );
    let invoke_b = context.plan.spec.invocations(
        paths,
        context
            .plan
            .spec
            .route_specs
            .iter()
            .filter(|entry| !entry.mode.is_upgrade()),
        &quote!(::core::convert::Infallible),
        &quote!(::core::convert::Infallible),
        false,
    );
    let incoming = &body.h2;
    let graph = if context
        .plan
        .entries
        .iter()
        .any(|entry| !entry.entry.guards.is_empty())
    {
        quote!(#h2::server::task::works::GuardedGraph)
    } else {
        quote!(#h2::server::task::works::PlainGraph)
    };
    let params = shape.parameters(quote! {
        #id: #fiber::Identity + 'd,
        #wire: #fiber::dope::manifold::network::wire::Spec + #env,
    });
    let call_a = shape.core.with_native(
        quote!(#fiber::manifold::runtime::Prepared<#h2::server::Target<'d, #id>>),
        &id,
        &wire,
        &h2_queue.ty,
    );
    let ctor = quote!(#name<#core_id #call_a, #core::life::mode::Disabled, ()>);
    let request = quote!(#core_id #call_a);
    let queue_t = if context.exec.queued().next().is_some() {
        h2_queue.ty.clone()
    } else {
        quote!(::core::convert::Infallible)
    };
    let actual_b = quote!(#bounds #task_b #prod_b #invoke_b);
    let selected = if context.exec.queued().next().is_some() {
        let contract = quote!(#h2::server::task::raw::Queued<'d, #id, #request>);
        let methods = emit(paths, context, h2_queue, incoming, &contract);
        quote! {
            unsafe impl #params #contract for #queue_t
            where #actual_b {
                #methods
            }
        }
    } else {
        proc_macro2::TokenStream::new()
    };
    let task = names.local("__task");
    let [call, observe] = names.locals(["__call", "__observe"]);
    let this = names.local("this");
    let [f_tasks, f_quotas] = ["tasks", "quotas"].map(local);
    let active = context.exec.queued().next().is_some();
    let carrier = names.local("__connection");
    let [capacity, stream, owner, cause] =
        names.locals(["__capacity", "__stream", "__owner", "__cause"]);
    let removed = names.lifetime("__removed");
    let (idx_type, reg_type, new_idx, count, take, close) =
        if active {
            (
                quote!(#core::o3::depot::map::direct::Table<#h2::stream::Key, #full<#brand, 'd, #id>>),
                quote!(#h2::server::task::registry::Table),
                quote!(#core::o3::depot::map::direct::Table::try_new(#capacity)),
                quote!(#index.len()),
                quote!(#registry.take_stream(#index, #stream)),
                quote!(#registry.close(self.as_mut(), #index, #requests, #owner, #observe);),
            )
        } else {
            (
                quote!(()),
                quote!(()),
                quote!(::core::result::Result::Ok(())),
                quote!(0),
                quote!(::core::option::Option::None),
                proc_macro2::TokenStream::new(),
            )
        };
    let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
        quote!(#this.#f_quotas)
    } else {
        quote!(&mut [])
    };
    let (drive, cancel) = if active {
        (
            quote! {
                let #this = self.project();
                <#queue_t as #h2::server::task::raw::Queued<'d, #id, Self>>::drive(
                    #native, #this.#f_tasks, #quotas, #requests, #registry, #index,
                    #driver, #carrier, #limits,
                )
            },
            quote! {
                let #this = self.project();
                unsafe {
                    #task.cancel(#this.#f_tasks.scope(), #quotas, #call, #observe)
                }
            },
        )
    } else {
        (
            quote!((#core::manifold::server::drain::Progress::default(), false)),
            quote! { match *#task.task() {} },
        )
    };
    let plan = &parser.names.head_plan;
    let egress = decode::egress(
        paths, context.plan.spec, &context.plan.entries,
        &syn::Lifetime::new("'d", proc_macro2::Span::call_site()),
    );
    let target = quote!(#h2::server::Target<'d, #id>);
    let scope = names.local("__scope");
    let error = names.local("__error");
    let task_t = if active {
        quote!(#full<#brand, 'd, #id>)
    } else {
        quote!(::core::convert::Infallible)
    };
    let (own, ret) = if active {
        (
            quote!(#fiber::dope::core::executor::task::storage::fixed::schedule::queue::OwnerCause),
            quote!(#fiber::dope::core::executor::task::storage::fixed::schedule::queue::RetireCause),
        )
    } else {
        (quote!(::core::convert::Infallible), quote!(::core::convert::Infallible))
    };
    let [register, retire] = [quote!(register), quote!(try_retire)].map(|method| {
        if active {
            quote!(self.project_ref().#f_tasks.as_pin_ref().owners().#method(#owner).map_err(|#error| #error.cause()))
        } else {
            quote!(::core::result::Result::Ok(()))
        }
    });
    let (has, awake) = if active {
        (
            quote!(match self.project_ref().#f_tasks.as_pin_ref().owners().readiness(#scope) {
                #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Idle => false,
                #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Ready
                | #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Pending => true,
            }),
            quote!(self.project().#f_tasks.as_mut().scope().as_mut().try_wake(#scope)),
        )
    } else {
        (
            quote!(false),
            quote!(#fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Idle),
        )
    };
    let oarg = if active { quote!(#owner) } else { quote!(_) };
    let sarg = if active { quote!(#scope) } else { quote!(_) };
    let effects = quote! {
        fn register(self: ::core::pin::Pin<&Self>, #oarg: #fiber::dope::core::driver::schedule::ready::task::owner::Owner<#target>) -> Result<(), Self::OwnerCause> { #register }
        fn try_retire(self: ::core::pin::Pin<&Self>, #oarg: #fiber::dope::core::driver::schedule::ready::task::owner::Owner<#target>) -> Result<(), Self::RetireCause> { #retire }
        fn has_work(self: ::core::pin::Pin<&Self>, #sarg: #fiber::dope::core::driver::schedule::ready::task::owner::Scope<#target>) -> bool { #has }
        fn wake(self: ::core::pin::Pin<&mut Self>, #sarg: #fiber::dope::core::driver::schedule::ready::task::owner::Scope<#target>) -> #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake { #awake }
    };
    let (life_op, rows) = h2::task(paths, context, parser, h2, &h2_queue.ty, &ctor)?;
    let app = h2::application(paths, context, h2);
    Ok(quote! {
        #app
        impl #params #h2::server::task::raw::Worker<'d, #id> for #request
        where #actual_b {
            type Task = #task_t;
            type Plan = #plan;
            type Egress = #egress;
            type OwnerCause = #own;
            type RetireCause = #ret;
            type Work = #graph;

            fn task_count(#index: &Self::Index) -> usize {
                #count
            }

            fn take_task<#removed>(
                #registry: &#removed mut Self::Registry,
                #index: &mut Self::Index,
                #stream: #h2::stream::Key,
            ) -> ::core::option::Option<#h2::server::task::raw::Removed<#removed, Self::Task>> {
                #take
            }

            fn close_tasks<#mode>(
                #mutable self: ::core::pin::Pin<&mut Self>,
                #registry: &mut Self::Registry,
                #index: &mut Self::Index,
                #requests: &mut #h2::server::task::raw::Requests<Self::Incoming, 9>,
                #owner: #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                #observe: &mut #mode,
            )
            where
                #mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                    #h2::stream::Key,
                >,
            {
                #close
                if let ::core::result::Result::Err(#cause) =
                    <Self as #h2::server::task::raw::Worker<'d, #id>>::try_retire(
                        self.as_ref(),
                        #fiber::dope::core::driver::schedule::ready::task::owner::Owner::from(#owner),
                    )
                {
                    #core::life::Mode::diagnostic(#observe, &#cause);
                }
            }
            #effects
            fn cancel<#mode>(
                self: ::core::pin::Pin<&mut Self>,
                #task: #h2::server::task::raw::Removed<'_, Self::Task>,
                #call: #core::life::exchange::Id<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                    #h2::stream::Key,
                >,
                #observe: &mut #mode,
            )
            where #mode: #core::life::Mode<
                #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                #h2::stream::Key,
            > { #cancel }
            fn drive_tasks<#turn, #mode, #report, #fields>(
                self: ::core::pin::Pin<&mut Self>,
                #native: &mut #h2::server::task::raw::Turn<
                    '_, #turn, 'd,
                    #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                    #mode, #report,
                >,
                #carrier: &mut #h2::conn::machine::Connection<
                    'd, #h2::ServerRole, #fields,
                    #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
                #requests: &mut #h2::server::task::raw::Requests<Self::Incoming, 9>,
                #registry: &mut Self::Registry,
                #index: &mut Self::Index,
                #limits: &#h2::server::Config,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> (#core::manifold::server::drain::Progress, bool)
            where
                #mode: #core::life::Mode<#fiber::dope::manifold::network::listener::conn::Id<'d, #id>, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
                #report: #h2::server::app::Response<#core::life::exchange::Id<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                    #h2::stream::Key,
                >>,
                #fields: #http::field::metadata::section::rules::Policy,
            { #drive }
            #life_op
        }
        unsafe impl #params #h2::server::task::raw::Select<'d, #id, 9>
            for #request
        where #actual_b {
            type Incoming = #incoming;
            type Evidence = #h2::conn::event::Retirement;
            type Index = #idx_type;
            type Registry = #reg_type;

            fn index(
                #capacity: #core::o3::depot::capacity::Count,
            ) -> ::core::result::Result<Self::Index, #core::o3::alloc::Error> {
                #new_idx
            }
            #rows
        }
        #selected
    })
}
