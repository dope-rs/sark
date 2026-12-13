use proc_macro2::{Ident, TokenStream};
use quote::{ToTokens, quote};

use crate::{
    app::serve::handle::{self, head},
    macros::tokens::local,
    runtime::paths::{Path, Paths},
};

mod input;
mod layout;
mod request;
mod response;
pub(super) mod worker;

use input::Input;
use request::{task_begin, task_guard, task_poll};
use response::{task_events, task_response};

pub(in crate::app::serve::handle) fn lanes(h2: &Path) -> TokenStream {
    quote!({ #h2::server::task::WORK_LANES })
}

fn quotas(count: usize, app: &Ident) -> TokenStream {
    if count == 0 {
        quote!(&mut [])
    } else {
        let field = local("quotas");
        quote!(#app.#field)
    }
}

fn streams(
    paths: &Paths,
    [router, this, storage]: [&Ident; 3],
    turn: impl ToTokens,
    key: impl ToTokens,
    case: &Ident,
    quota: &TokenStream,
    app: Option<&Ident>,
) -> TokenStream {
    let h2 = &paths.h2;
    let fiber = &paths.fiber;
    let tasks = local("tasks");
    let (mutable, state, borrow) = match app {
        Some(app) => {
            let state = local("state");
            (
                Some(quote!(mut)),
                Some(quote!(let #app = *#this.#state;)),
                Some(quote!(.as_mut())),
            )
        }
        None => (None, None, None),
    };
    quote! {
        let #mutable #this = #router.core.as_mut().project();
        #state
        let #storage = #h2::server::task::run::Streams {
            scope: #fiber::task::Slot(#this.#tasks #borrow.reborrow()),
            table: #router.registry, index: #router.index, quota: #quota,
            connection: #turn.owner, key: #key, parent: #turn.wake, tag: #case,
        };
    }
}

fn task(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &head::Head,
    h2: &Path,
    def: &Input<'_>,
    queued: &TokenStream,
    ctor: &TokenStream,
) -> (TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let [identity, origin, fields, bundle, count, lane, prefix] = names.idents([
        "__ID", "__Origin", "__Fields", "__X", "__DATA", "__LANE", "__PREFIX",
    ]);
    let owner = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>);
    let [input, ledger, conn, data, boundary] = names.idents([
        "__input",
        "__ledger",
        "__connection",
        "__data",
        "__boundary",
    ]);
    let [head, opening, key] = names.idents(["__head", "__opening", "__key"]);
    let [turn, permit, router] = names.idents(["__turn", "__permit", "__http_router"]);
    let data_b = task_events(paths, context, h2, def);
    let build_b = task_poll(paths, context, def);
    let guard_b = task_guard(paths, context, h2, def);
    let output_b = task_response(paths, context, h2, def, queued, ctor);
    let control = names.ident("__guard_control");
    let selected = names.ident("__guard_turn");
    let current = names.ident("__current");
    let reset = quote! {
        <Self as #h2::server::task::run::Worker<'d,#identity>>::released(
            #router,#current.native,#core::life::exchange::Id::new(#current.turn.owner,#key),#control,#current.turn.mode,
        );
    };
    let guard_b = if def.routes.iter().any(|route| route.guard.is_some()) {
        quote! {
            let #key=#current.row.key();
            let (#control,#selected)={#guard_b};
            if let ::core::ops::ControlFlow::Break(#control)=#control { #reset }
            #selected
        }
    } else {
        guard_b
    };
    let (leaves, reject) = task_begin(paths, context, h2, def);
    let lanes = lanes(h2);
    let starts=[false,true].into_iter().map(|prefixed| {
        let fallback = prefixed.then(|| {
            let policy = names.ident("__Fallback");
            quote!(#policy: #h2::server::task::run::Fallback,)
        });
        let (name,param,policy)=if prefixed {
            (quote!(begin_prefix),quote!(const #prefix:usize,#fields:#core::http::field::metadata::section::rules::RawSelection,),
                quote!(#core::http::field::metadata::section::rules::RetainRaw<#prefix,#fields>))
        } else {
            (quote!(begin),TokenStream::new(),quote!(Self::Plan))
        };
        let body = parser.parse(paths, context.plan.spec, &context.plan.entries, !prefixed, Some((&leaves, &reject)));
        quote! {
        fn #name<#origin:#core::body::credit::Origin,#fallback #bundle,#param>(
            #router:&mut #h2::server::task::works::Router<'_,Self,Self::Registry,Self::Index>,
            #head:#core::http::field::metadata::section::state::decode::Head<#policy>,
            #opening:&mut #h2::server::task::run::Opening<'_, '_, '_, '_, 'd, Self::Incoming<#origin>, #origin, #bundle, #lanes>,
            #permit:#fiber::dope::core::driver::schedule::app::Permit<'_, 'd>,
        )->Result<::core::ops::ControlFlow<#h2::frame::numbers::ErrorCode>,#h2::conn::Error>
        where
            #bundle: #h2::server::lane::Plan<'d, Conn = #owner, Fields = #policy, Evidence = #h2::conn::event::Retirement>,
        { #body }
        }
    });
    let key_ty = paths.h2_key();
    let row = quote!(#core::o3::depot::queue::indexed::lanes::entry::raw::Slot<
        '_, #key_ty, Self::Incoming<#origin>, #lanes, #core::o3::depot::map::keyed::exact::phase::Occupied,
    >);
    let cur_type =
        quote!(#h2::server::task::run::Input<'_, '_, '_, '_, 'd, #row, #origin, #bundle>);
    (
        quote!(#(#starts)*),
        quote! {
            fn data<#origin:#core::body::credit::Origin,#bundle,const #count:usize>(
                #router:&mut #h2::server::task::works::Router<'_,Self,Self::Registry,Self::Index>,
                #current:#cur_type,
                #data:[#h2::conn::event::DataPayload<'d>;#count],
                #boundary:#core::manifold::stream::Boundary,
            )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
            where
                [(); #count]: #h2::conn::event::AtMostOne,
                #bundle: #h2::server::lane::Plan<'d, Conn = #owner, Evidence = Self::Evidence>,
            { #data_b }

            fn select<#origin:#core::body::credit::Origin,#bundle,const #lane:usize>(
                #router:&mut #h2::server::task::works::Router<'_,Self,Self::Registry,Self::Index>,
                #current:#cur_type,
            )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
            where
                #bundle: #h2::server::lane::Plan<'d, Conn = #owner, Evidence = Self::Evidence>,
            {
                if #lane==#h2::server::task::works::ADMISSION_LANE { #guard_b } else {
                    let #h2::server::task::run::Input { row: #input, ledger: #ledger, native: #conn, turn: #turn } = #current;
                    if #lane==#h2::server::task::works::BUILD_LANE { #build_b } else { #output_b }
                }
            }
        },
    )
}

fn select(phase: &Ident, variant: &Ident, value: &Ident) -> TokenStream {
    quote!(|#value| match #value {
        #phase::#variant(#value) => #value,
        _ => ::core::unreachable!("phase"),
    })
}

pub(super) fn application(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> TokenStream {
    let core = &paths.core;
    let fiber = &paths.fiber;
    let name = &context.name;
    let key_ty = paths.h2_key();
    let lanes = lanes(h2);
    let [f_core, f_stamp] = ["core", "stamp"].map(local);
    let variants = [false, true].into_iter().filter(|mixed| !mixed || matches!(paths.grpc, Path::Found(_))).map(|mixed| {
        let (extra, service, state, failure, build, fields, egress, bound, layout, make, release, close, quiet, deadline, drive) = if mixed {
            let grpc = &paths.grpc;
            let bank = quote!(&'__bank #grpc::server::Bank<__G>);
            let spec = quote!(<#bank as #h2::server::app::Spec<'d, __ID>>);
            (
                quote!('__bank, __G,),
                bank,
                quote!(#spec::State),
                quote!(#spec::Failure),
                quote!(#spec::Build),
                quote!(#core::http::field::metadata::section::rules::RetainRaw<{ #grpc::protocol::section::PREFIX }, #grpc::protocol::section::Destination>),
                quote!(#spec::Egress),
                quote! {
                    __G: #grpc::server::call::Application<'d> + #h2::server::task::run::Fallback,
                },
                quote!(#spec::layout(&self.#f_stamp.1, &())),
                quote!(#spec::state(&self.#f_stamp.1, capacity, &()).map_err(#h2::server::task::Build::Service)?),
                quote! {
                    if matches!(*egress, #core::manifold::schedule::Egress::Released) {
                        state.0.wake_egress();
                        state.2.released();
                        *egress = #core::manifold::schedule::Egress::Unchanged;
                    }
                },
                quote!(state.2.close(native, report.as_deref_mut());),
                quote!(matches!(state.2.activity(egress), #core::manifold::schedule::Quiescence::Quiet)),
                quote!(state.2.deadline()),
                quote! {
                    service_state.drive(
                        &mut router, book, input, execution,
                        (&mut turn, driver), egress,
                    )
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
                        book.wake_egress();
                    }
                    Ok(<__Core::Work as #h2::server::task::works::Schedule<'d, __ID, __Core>>::ingress(
                        execution, book, input, &mut router,
                        &mut turn, driver,
                    )?)
                },
            )
        };
        let slot = if mixed { quote!(service_state) } else { quote!(_) };
        quote! {
            impl<'d, #extra __ID, __Core> #h2::server::app::Spec<'d, __ID>
                for #name<__Core, #core::life::mode::Disabled, (__Core::Registry, #service)>
            where
                __ID: #fiber::dope::core::driver::route::Identity + 'd,
                __Core: #h2::server::task::run::Worker<'d, __ID>,
                #bound
            {
                type Failure = #failure;
                type Fields = #fields;
                type Evidence = #h2::conn::event::Retirement;
                type Egress = #egress;
                type State = (
                    #h2::server::task::run::Requests<'d, __Core, #lanes>,
                    __Core::Index, #state,
                );
                type Work = __Core::Work;
                type Config = #h2::server::Config;
                type Due = #h2::server::task::timers::Due;
                type Build = #h2::server::task::Build<#build>;
                const TIMING: bool = #mixed;
                const FAULT: bool = #mixed;

                fn expire<__Mode, __Timers>(
                    self: ::core::pin::Pin<&mut Self>, state: &mut Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #core::http::field::metadata::block::Plan, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut #core::manifold::deadline::control::Project<'_, 'd, __Mode, __Timers, #key_ty>,
                    egress: &mut #core::manifold::schedule::Egress,
                ) -> #h2::server::task::response::Deadline
                where
                    __Mode: #core::life::Mode<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #key_ty,
                    >,
                    __Timers: #core::manifold::deadline::control::State<
                        'd, #key_ty, Due: ::core::convert::Into<#h2::server::task::timers::Due>,
                    >,
                {
                    #release
                    let this = self.project();
                    let (requests, index, _) = state;
                    requests.enter(|book| {
                        book.expire(this.#f_core, &mut this.#f_stamp.0, owner, index, native, mode)
                    })
                }

                fn layout(&self, _: &Self::Config) -> #h2::server::app::Layout { #layout }

                fn state(&self, capacity: #h2::server::app::Capacity, _: &Self::Config)
                    -> Result<Self::State, Self::Build>
                {
                    let book = #h2::server::task::run::Requests::try_new(capacity.streams())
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
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #key_ty,
                > {
                    if let Err(cause) = self.project_ref().#f_core.register(
                        #fiber::dope::core::driver::schedule::ready::node::owner::Owner::from(owner),
                    ) {
                        mode.diagnostic(&cause);
                        return #fiber::dope::manifold::app::receive::Outcome::Failed(
                            #fiber::dope::manifold::app::receive::Failure::Contract,
                        );
                    }
                    mode.observe(#core::life::Event::SessionOpened(owner));
                    #fiber::dope::manifold::app::receive::Outcome::Continue
                }

                fn drive<'__s, '__w, '__work, __Wire, __X>(
                    self: ::core::pin::Pin<&mut Self>, state: &mut Self::State,
                    input: #h2::server::runtime::input::Ingress<'_, '__s, '__w, 'd, __ID, Self, __Wire>,
                    execution: &mut Self::Work,
                    mut turn: #h2::server::task::run::Turn<'_, '__work, 'd, __X, Self::Config>,
                    driver: &mut #fiber::dope::core::driver::Local<'d>,
                    egress: #core::manifold::schedule::Egress,
                ) -> Result<#core::manifold::server::drain::Progress, #h2::server::app::Error<Self::Failure>>
                where
                    'd: '__w,
                    __Wire: #fiber::dope::manifold::network::wire::Spec + '__w,
                    __X: #h2::server::lane::Plan<
                        'd,
                        Conn = #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                        Fields = Self::Fields,
                        Evidence = Self::Evidence,
                    >,
                {
                    let this = self.project();
                    let (registry, _) = this.#f_stamp;
                    let (book, index, #slot) = state;
                    let mut router = #h2::server::task::works::Router { core: this.#f_core, registry, index };
                    #drive
                }

                fn has_work(
                    self: ::core::pin::Pin<&Self>, state: &Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #core::http::field::metadata::block::Plan, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    limits: &Self::Config,
                ) -> bool {
                    <__Core::Work as #h2::server::task::works::Schedule<'d, __ID, __Core>>::is_ready(
                        &state.0, native, limits.max_outbound_bytes,
                    )
                }

                fn activity(
                    state: &Self::State, egress: #core::manifold::schedule::Egress,
                ) -> #core::manifold::schedule::Quiescence {
                    if state.0.progress(egress) == #core::manifold::schedule::Quiescence::Quiet
                        && __Core::task_count(&state.1) == 0 && #quiet
                    {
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
                        'd, #core::http::field::metadata::block::Plan, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut __Mode,
                    mut report: ::core::option::Option<&mut #core::life::session::report::Close>,
                )
                where __Mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #key_ty,
                > {
                    #close
                    mode.observe(#core::life::Event::SessionClosing(owner));
                    let this = self.project();
                    let (requests, index, _) = state;
                    requests.enter(|book| {
                        __Core::close_tasks(
                            this.#f_core, &mut this.#f_stamp.0, index, book, owner, mode, report.as_deref_mut(),
                        );
                        book.close(native, owner, mode, report);
                    });
                }

                fn retired<__Mode>(
                    self: ::core::pin::Pin<&Self>, state: &Self::State,
                    native: &#h2::conn::machine::Connection<
                        'd, #core::http::field::metadata::block::Plan, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut __Mode,
                )
                where __Mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #key_ty,
                > {
                    state.0.retired::<__ID, _, _>(&state.1, native, owner, mode);
                }
            }
        }
    });
    quote!(#(#variants)*)
}
