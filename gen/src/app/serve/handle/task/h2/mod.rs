use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};

use crate::{
    app::{
        serve::handle::{self, head},
        spec,
    },
    macros::tokens::local,
    runtime::paths::{Path, Paths},
    types::Generics,
};

pub(in crate::app::serve::handle) mod input;
mod layout;
mod request;
mod response;
pub(super) mod worker;

use request::{task_begin, task_guard, task_poll};
use response::{task_events, task_response};

fn quotas(count: usize, app: &Ident) -> TokenStream {
    if count == 0 {
        quote!(&mut [])
    } else {
        let field = local("quotas");
        quote!(#app.#field)
    }
}

pub(super) fn task(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &head::Head,
    h2: &Path,
    queued: &TokenStream,
    ctor: &TokenStream,
) -> syn::Result<(TokenStream, TokenStream)> {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let [
        identity,
        origin,
        fields,
        mode_t,
        report_t,
        count,
        lane,
        prefix,
    ] = names.idents([
        "__ID", "__Origin", "__Fields", "__Mode", "__Report", "__DATA", "__LANE", "__PREFIX",
    ]);
    let [input, ledger, conn, data, boundary, registry, index, limits] = names.locals([
        "__input",
        "__ledger",
        "__connection",
        "__data",
        "__boundary",
        "__registry",
        "__index",
        "__limits",
    ]);
    let [head, requests, key] = names.locals(["__head", "__book", "__key"]);
    let [turn, permit] = names.locals(["__turn", "__permit"]);
    let data_b = task_events(paths, context, h2)?;
    let build_b = task_poll(paths, context)?;
    let guard_b = task_guard(paths, context, h2)?;
    let output_b = task_response(paths, context, h2, queued, ctor)?;
    let control = names.local("__guard_control");
    let selected = names.local("__guard_turn");
    let reset = quote! {
        #h2::server::task::raw::Worker::released(
            self.as_mut(),#conn,#registry,#index,#turn.owner,#key,#control,#turn.mode,
        );
    };
    let guard_b = if context
        .plan
        .entries
        .iter()
        .any(|item| !item.entry.guards.is_empty())
    {
        quote! {
            let #key=#input.key();
            let (#control,#selected)={#guard_b};
            if let ::core::ops::ControlFlow::Break(#control)=#control { #reset }
            #selected
        }
    } else {
        guard_b
    };
    let starts=[false,true].into_iter().map(|prefixed| -> syn::Result<TokenStream> {
        let (name,param,policy)=if prefixed {
            (quote!(begin_prefix),quote!(const #prefix:usize,#fields:#http::field::metadata::section::rules::RawSelection,),
                quote!(#http::field::metadata::section::rules::RetainRaw<#prefix,#fields>))
        } else {
            (quote!(begin),TokenStream::new(),quote!(Self::Plan))
        };
        let body=task_begin(paths,context,parser,h2,!prefixed)?;
        Ok(quote! {
        fn #name<#mode_t,#report_t,#param>(
            mut self: ::core::pin::Pin<&mut Self>,
            #head:#http::field::metadata::section::state::decode::Head<#policy>,
            #requests:&mut #h2::server::task::raw::Requests<Self::Incoming,9>,
            #conn:&mut #h2::conn::machine::Connection<
                'd,#h2::ServerRole,#policy,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
            >,
            #key:#h2::stream::Key,
            #boundary:#core::manifold::stream::Boundary,
            #permit:#fiber::dope::core::driver::schedule::app::Permit<'_, 'd>,
            #registry:&mut Self::Registry,
            #index:&mut Self::Index,
            #limits:&#h2::server::Config,
            #turn:&mut #h2::server::task::raw::Turn<'_, '_, 'd,
                #fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#mode_t,#report_t>,
        )->Result<::core::ops::ControlFlow<#h2::frame::numbers::ErrorCode>,#h2::conn::Error>
        where
            #mode_t: #core::life::Mode<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
            #report_t:#h2::server::app::Response<#core::life::exchange::Id<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#h2::stream::Key>>,
        { #body }
        })
    }).collect::<syn::Result<Vec<_>>>()?;
    Ok((
        quote!(#(#starts)*),
        quote! {
            fn data<#origin:#core::body::credit::Origin,#fields,#mode_t,#report_t,const #count:usize>(
                mut self: ::core::pin::Pin<&mut Self>,
                mut #input:#core::body::credit::raw::Loan<
                    #core::o3::mem::slot::Occupied<'_,#core::manifold::schedule::Entry<
                        '_,#h2::stream::Key,Self::Incoming,9,
                    >>,#origin,
                >,
                #ledger:&mut #core::body::credit::raw::Ledger<'_,#origin>,
                #conn:&mut #h2::conn::machine::Connection<
                    'd,#h2::ServerRole,#fields,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
                #data:[#h2::conn::event::raw::DataPayload<'d>;#count],
                #boundary:#core::manifold::stream::Boundary,
                #registry:&mut Self::Registry,
                #index:&mut Self::Index,
                #limits:&#h2::server::Config,
                #turn:&mut #h2::server::task::raw::Turn<'_, '_, 'd,
                    #fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#mode_t,#report_t>,
            )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
            where
                #fields:#http::field::metadata::section::rules::Policy,
                #mode_t: #core::life::Mode<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
                #report_t:#h2::server::app::Response<#core::life::exchange::Id<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#h2::stream::Key>>,
            { #data_b }

            unsafe fn select<#origin:#core::body::credit::Origin,#fields,#mode_t,#report_t,const #lane:usize>(
                mut self: ::core::pin::Pin<&mut Self>,
                mut #input:#core::body::credit::raw::Loan<
                    #core::o3::mem::slot::Occupied<'_,#core::manifold::schedule::Entry<
                        '_,#h2::stream::Key,Self::Incoming,9,
                    >>,#origin,
                >,
                #ledger:&mut #core::body::credit::raw::Ledger<'_,#origin>,
                #conn:&mut #h2::conn::machine::Connection<
                    'd,#h2::ServerRole,#fields,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
                #registry:&mut Self::Registry,
                #index:&mut Self::Index,
                #limits:&#h2::server::Config,
                #turn:&mut #h2::server::task::raw::Turn<'_, '_, 'd,
                    #fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#mode_t,#report_t>,
            )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
            where
                #fields:#http::field::metadata::section::rules::Policy,
                #mode_t: #core::life::Mode<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
                #report_t:#h2::server::app::Response<#core::life::exchange::Id<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#h2::stream::Key>>,
            {
                if #lane==7 { #build_b }
                else if #lane==8 { #guard_b }
                else { #output_b }
            }
        },
    ))
}

fn find_case<'a>(input: &'a syn::ItemEnum, name: &Ident) -> syn::Result<&'a syn::Variant> {
    input
        .variants
        .iter()
        .find(|variant| variant.ident == *name)
        .ok_or_else(|| syn::Error::new_spanned(name, "missing request case"))
}

fn field_type<'a>(variant: &'a syn::Variant, name: &str) -> syn::Result<&'a syn::Type> {
    variant
        .fields
        .iter()
        .find(|field| field.ident.as_ref().is_some_and(|ident| ident == name))
        .map(|field| &field.ty)
        .ok_or_else(|| syn::Error::new_spanned(variant, "missing request field"))
}

fn product(input: &syn::ItemEnum, variant: &syn::Variant) -> TokenStream {
    let name = format_ident!("{}{}", input.ident, variant.ident);
    let selected = product_generics(input, variant);
    let call_a = selected.application();
    quote!(#name #call_a)
}

fn product_generics(input: &syn::ItemEnum, variant: &syn::Variant) -> Generics {
    let mut generics = Generics::new(input.generics.clone());
    if matches!(
        variant.ident.to_string().as_str(),
        "Status" | "Head" | "Body" | "End" | "Task"
    ) {
        generics.predicates.clear();
    }
    generics.used_by(variant.fields.iter().map(|field| &field.ty), [], false)
}

fn selected_parts(spec: &spec::Spec, input: &Ident, layout: &TokenStream) -> TokenStream {
    let [metadata, value, row] =
        spec.state_generics
            .locals(["__selected_metadata", "__selected_value", "__selected_row"]);
    quote! {
        let #metadata = #input.as_mut_ptr();
        let #value = unsafe { (*#metadata.as_ptr()).as_mut_ptr() }.cast::<#layout>();
        let #value = unsafe { #input.project(#value) };
        let #row = unsafe { #metadata.as_ptr().read() };
    }
}

fn selected_row(spec: &spec::Spec, input: &Ident) -> TokenStream {
    let [metadata, row] = spec
        .state_generics
        .locals(["__selected_metadata", "__selected_row"]);
    quote! {
        let mut #metadata = ::core::mem::ManuallyDrop::new(#input.into_uninit());
        let #row = unsafe { #metadata.as_mut_ptr().as_mut().assume_init_read() };
    }
}

pub(super) fn application(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> TokenStream {
    let core = &paths.core;
    let fiber = &paths.fiber;
    let name = &context.name;
    let [f_core, f_stamp] = ["core", "stamp"].map(local);
    let variants = [false, true].into_iter().filter(|mixed| !mixed || matches!(paths.grpc, Path::Found(_))).map(|mixed| {
        let (extra, service, state, failure, build, fields, egress, bound, layout, make, release, close, quiet, deadline, drive) = if mixed {
            let grpc = &paths.grpc;
            let bank = quote!(&'__bank #grpc::server::Bank<__G>);
            let spec = quote!(<#bank as #h2::server::app::raw::Spec<'d, __ID>>);
            (
                quote!('__bank, __G, __Route, __Items, __Meta,),
                bank,
                quote!(#spec::State),
                quote!(#spec::Failure),
                quote!(#spec::Build),
                quote!(#grpc::protocol::section::Plan<#grpc::protocol::section::Destination>),
                quote!(#spec::Egress),
                quote! {
                    __G: #grpc::server::call::raw::Application<'d,
                        Call = #grpc::server::call::raw::State<'d, __Route, __Items, #grpc::Code, __Meta>>,
                    __Items: ::core::iter::Iterator,
                    for<'__value> &'__value <__Items as ::core::iter::Iterator>::Item:
                        #core::o3::buffer::raw::Initializer,
                    __Meta: ::core::default::Default + ::core::convert::From<#grpc::metadata::Decoded>,
                },
                quote!(#spec::layout(&self.#f_stamp.1, &())),
                quote!(#spec::state(&self.#f_stamp.1, capacity, &()).map_err(#h2::server::task::Build::Service)?),
                quote! {
                    if matches!(*egress, #core::manifold::schedule::Egress::Released) {
                        unsafe { state.0.parts_mut() }.0.wake_egress();
                        state.2.released();
                        *egress = #core::manifold::schedule::Egress::Unchanged;
                    }
                },
                quote!(state.2.close(native);),
                quote!(matches!(state.2.activity(), #core::manifold::schedule::Quiescence::Quiet)),
                quote!(state.2.deadline()),
                quote! {
                    unsafe { service_state.drive(
                        router, book, registry, index, native, source, execution, limits,
                        &mut turn, driver, egress,
                    ) }
                },
            )
        } else {
            (
                TokenStream::new(), quote!(()), quote!(()), quote!(::core::convert::Infallible),
                quote!(::core::convert::Infallible), quote!(__Core::Plan), quote!(__Core::Egress), TokenStream::new(),
                quote!(#h2::server::app::Layout::new(0, 0)), quote!(()),
                TokenStream::new(), TokenStream::new(), quote!(true), quote!(None),
                quote! {
                    if matches!(egress, #core::manifold::schedule::Egress::Released) {
                        unsafe { book.parts_mut() }.0.wake_egress();
                    }
                    Ok(unsafe { <__Core::Work as #h2::server::task::works::raw::Schedule<'d, __ID, __Core>>::ingress(
                        execution, book, native, source, router, registry, index, limits,
                        &mut turn, driver,
                    ) }?)
                },
            )
        };
        let slot = if mixed { quote!(service_state) } else { quote!(_) };
        quote! {
            impl<'d, #extra __ID, __Core> #h2::server::app::raw::Spec<'d, __ID>
                for #name<__Core, #core::life::mode::Disabled, (__Core::Registry, #service)>
            where
                __ID: #fiber::dope::core::driver::route::Identity + 'd,
                __Core: #h2::server::task::raw::Worker<'d, __ID>,
                #bound
            {
                type Failure = #failure;
                type Fields = #fields;
                type Evidence = #h2::conn::event::Retirement;
                type Egress = #egress;
                type State = (
                    #h2::server::task::raw::Requests<__Core::Incoming, 9>,
                    __Core::Index, #state,
                );
                type Work = __Core::Work;
                type Config = #h2::server::Config;
                type Build = #h2::server::task::Build<#build>;
                const TIMING: bool = #mixed;
                const FAULT: bool = #mixed;

                fn layout(&self, _: &Self::Config) -> #h2::server::app::Layout { #layout }

                fn state(&self, capacity: #h2::server::app::Capacity, _: &Self::Config)
                    -> Result<Self::State, Self::Build>
                {
                    let book = #h2::server::task::raw::Requests::try_new(capacity.streams())
                        .map_err(#h2::server::task::Build::Book)?;
                    let index = __Core::index(capacity.streams())
                        .map_err(#h2::server::task::Build::Tasks)?;
                    Ok((book, index, #make))
                }

                fn accept<__Mode>(
                    self: ::core::pin::Pin<&Self>,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut __Mode,
                ) -> #fiber::dope::manifold::app::receive::Outcome
                where __Mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #h2::stream::Key,
                > {
                    if let Err(cause) = self.project_ref().#f_core.register(
                        #fiber::dope::core::driver::schedule::ready::task::owner::Owner::from(owner),
                    ) {
                        mode.diagnostic(&cause);
                        return #fiber::dope::manifold::app::receive::Outcome::Failed(
                            #fiber::dope::manifold::app::receive::Failure::Contract,
                        );
                    }
                    mode.observe(#core::life::Event::SessionOpened(owner));
                    #fiber::dope::manifold::app::receive::Outcome::Continue
                }

                fn expire<__Mode, __Timers>(
                    self: ::core::pin::Pin<&mut Self>, state: &mut Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut #h2::server::state::Projection<'_, 'd, __Mode, __Timers>,
                    egress: &mut #core::manifold::schedule::Egress,
                ) -> #h2::server::task::response::Deadline
                where
                    __Mode: #core::life::Mode<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #h2::stream::Key,
                    >,
                    __Timers: #h2::server::task::timers::Policy<'d>,
                {
                    #release
                    let this = self.project();
                    state.0.expire(this.#f_core, &mut this.#f_stamp.0, owner, &mut state.1, native, mode)
                }

                unsafe fn drive<'__s, '__w, '__work, __Wire, __Mode, __Report>(
                    self: ::core::pin::Pin<&mut Self>, state: &mut Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    source: Option<&mut #h2::server::runtime::input::raw::Source<'__s, '__w, 'd, __Wire>>,
                    execution: &mut Self::Work, limits: &Self::Config,
                    work: #fiber::dope::core::driver::schedule::app::Work<'__work, 'd>,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    wake: #fiber::dope::core::driver::schedule::ready::Target<'d>,
                    driver: &mut #fiber::dope::core::driver::Local<'d>,
                    mode: &mut __Mode, report: &mut __Report,
                    egress: #core::manifold::schedule::Egress,
                ) -> Result<#core::manifold::server::drain::Progress, #h2::server::app::Error<Self::Failure>>
                where
                    'd: '__w,
                    __Wire: #fiber::dope::manifold::network::wire::Spec + '__w,
                    __Mode: #core::life::Mode<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                        #h2::stream::Key, Observer: #h2::server::task::timers::Transitions,
                    >,
                    __Report: #h2::server::app::Diagnostic<Self::Failure,
                        #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>>,
                {
                    let this = self.project();
                    let (registry, _) = this.#f_stamp;
                    let (book, index, #slot) = state;
                    let router = this.#f_core;
                    let mut turn = #h2::server::task::raw::Turn { owner, work, wake, mode, report };
                    #drive
                }

                fn has_work(
                    self: ::core::pin::Pin<&Self>, state: &Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    limits: &Self::Config,
                ) -> bool {
                    <__Core::Work as #h2::server::task::works::raw::Schedule<'d, __ID, __Core>>::is_ready(
                        &state.0, native, limits.max_outbound_bytes,
                    )
                }

                fn activity(state: &Self::State) -> #core::manifold::schedule::Quiescence {
                    if state.0.parts().0.is_empty() && __Core::task_count(&state.1) == 0 && #quiet {
                        #core::manifold::schedule::Quiescence::Quiet
                    } else {
                        #core::manifold::schedule::Quiescence::Busy
                    }
                }

                fn deadline(&self, state: &Self::State)
                    -> Option<#fiber::dope::core::driver::schedule::clock::Deadline<'d>>
                { #deadline }

                fn closing<__Mode>(
                    self: ::core::pin::Pin<&mut Self>, state: &mut Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut __Mode,
                )
                where __Mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #h2::stream::Key,
                > {
                    #close
                    mode.observe(#core::life::Event::SessionClosing(owner));
                    let this = self.project();
                    __Core::close_tasks(
                        this.#f_core, &mut this.#f_stamp.0, &mut state.1, &mut state.0, owner, mode,
                    );
                    state.0.close(native, owner, mode);
                }

                fn retired<__Mode>(
                    self: ::core::pin::Pin<&Self>, state: &Self::State,
                    native: &#h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut __Mode,
                )
                where __Mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #h2::stream::Key,
                > {
                    state.0.retired::<__ID, __Core, _, _>(&state.1, native, owner, mode);
                }
            }
        }
    });
    quote!(#(#variants)*)
}
