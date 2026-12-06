use crate::{
    app::{inputs, route::Method, spec},
    runtime::{H1, paths::Paths},
};

mod duplex;
mod flat;
mod task;

pub(in crate::app::serve) use task::Task;

fn tag_repr(last: usize) -> syn::Ident {
    let ty = if u8::try_from(last).is_ok() {
        "u8"
    } else if u16::try_from(last).is_ok() {
        "u16"
    } else if u32::try_from(last).is_ok() {
        "u32"
    } else {
        "usize"
    };
    syn::Ident::new(ty, proc_macro2::Span::call_site())
}

pub(in crate::app::serve) struct TaskSpec {
    slot: usize,
    quota: Option<usize>,
}

pub(in crate::app::serve) struct RouteSpec<'a, M> {
    pub(in crate::app::serve) entry: &'a spec::Entry,
    pub(in crate::app::serve) kind: spec::Kind,
    pub(in crate::app::serve) mode: M,
    prepared: syn::Ident,
}

impl<'a, M> RouteSpec<'a, M> {
    fn new(index: usize, entry: &'a spec::Entry, kind: spec::Kind, mode: M) -> Self {
        Self {
            entry,
            kind,
            mode,
            prepared: quote::format_ident!("R{index:04}"),
        }
    }
}

impl RouteSpec<'_, Mode<'_>> {
    pub(in crate::app::serve) fn is_bodyless(&self) -> bool {
        matches!(self.entry.method, Method::Get | Method::Head)
    }

    pub(in crate::app::serve) fn is_streaming(&self) -> bool {
        self.entry.method != Method::Head
            && match &self.mode {
                Mode::Fiber { fiber, .. } => fiber.stream,
                mode => matches!(mode, Mode::Stream { .. }),
            }
    }
}

pub(in crate::app::serve) enum Mode<'a> {
    Sync,
    Fiber { task: TaskSpec, fiber: Fiber<'a> },
    Stream { task: TaskSpec },
    Duplex { family: duplex::Id },
}

pub(in crate::app::serve) struct Fiber<'a> {
    stream: bool,
    body: &'a inputs::Body,
    slot: usize,
    future: syn::Ident,
    maker: syn::Ident,
}

pub(in crate::app::serve) struct Execution<'a, 'spec> {
    tasks: Vec<Task<'a, 'spec>>,
    fibers: Vec<(Task<'a, 'spec>, &'a Fiber<'spec>)>,
    identity: syn::Ident,
    fiber: syn::Ident,

    slab_bounds: Vec<proc_macro2::TokenStream>,
}

impl<'a, 'spec> Execution<'a, 'spec> {
    fn new(paths: &Paths, plan: &'a ProtocolPlan<'spec>) -> Self {
        let spec = plan.spec;
        let l_env = spec.state_generics.lifetime("env");
        let ns_fiber = &paths.fiber;
        let mut tasks = Vec::new();
        let mut fibers = Vec::new();
        let mut slabs = Vec::new();
        let owner = &spec.name;
        for route in &plan.entries {
            let task = match &route.mode {
                Mode::Fiber { task: spec, fiber } => {
                    let task = Task::new(route, spec);
                    let future = &fiber.future;
                    slabs.push(quote::quote! {
                        #future: #ns_fiber::dope::core::executor::task::Fiber<'d> + #l_env,
                    });
                    if let Some(inline) = &route.entry.inline {
                        let bound = &inline.bound;
                        slabs.push(quote::quote!(
                            #bound: #ns_fiber::o3::buffer::resident::bound::Bound + 'static,
                        ));
                    }
                    fibers.push((task, fiber));
                    task
                }
                Mode::Stream { task: spec } => Task::new(route, spec),
                Mode::Sync | Mode::Duplex { .. } => continue,
            };
            tasks.push(task);
        }
        Self {
            tasks,
            fibers,
            identity: quote::format_ident!("__{}Task", owner),
            fiber: quote::format_ident!("__{}Fiber", owner),
            slab_bounds: slabs,
        }
    }

    pub(in crate::app::serve) fn tasks(&self) -> &[Task<'a, 'spec>] {
        &self.tasks
    }

    pub(in crate::app::serve) fn fibers(&self) -> &[(Task<'a, 'spec>, &'a Fiber<'spec>)] {
        &self.fibers
    }

    pub(in crate::app::serve) fn queued(&self) -> impl Iterator<Item = Task<'a, 'spec>> + Clone {
        self.tasks.iter().copied().filter(|task| task.is_queued())
    }

    pub(in crate::app::serve) fn stream_reqs(
        &self,
        paths: &Paths,
        spec: &spec::Spec,
    ) -> Vec<proc_macro2::TokenStream> {
        let core = &paths.core;
        let fiber = &paths.fiber;
        let http = &paths.http;
        let state = spec.state.ty();
        self.tasks
            .iter()
            .filter(|task| matches!(task.route.mode, Mode::Stream { .. }))
            .map(|task| {
                let route = task.route();
                quote::quote! {
                    <#route as #core::manifold::Route<#state>>::Stream<'d>:
                        #fiber::dope::core::executor::task::Stream<'d, Item: ::core::convert::TryInto<
                            #http::payload::response::dispatch::chunk::Chunk<'d>,
                            Error: ::core::fmt::Debug,
                        >>,
                }
            })
            .collect()
    }

    pub(in crate::app::serve) fn task_bounds(
        &self,
        paths: &Paths,
        spec: &spec::Spec,
        in_type: &proc_macro2::TokenStream,
        ranges: &proc_macro2::TokenStream,
    ) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
        use quote::quote;
        let core = &paths.core;
        let fiber = &paths.fiber;
        let state = spec.state.ty();
        let env = spec.state_generics.lifetime("env");
        let mut routes = proc_macro2::TokenStream::new();
        let mut makers = proc_macro2::TokenStream::new();
        for (task, exec) in &self.fibers {
            let route = task.route();
            let future = &exec.future;
            let maker = &exec.maker;
            if let Some(inline) = &task.route.entry.inline {
                let http = &paths.http;
                let request = &inline.request;
                let output = &inline.output;
                let bound = &inline.bound;
                makers.extend(quote! {
                    #request: #core::route::Own<'d, #in_type, #ranges>,
                    #output: #http::payload::response::dispatch::Emit<'d, 'd, #route, #ranges,
                        Kind = #http::payload::response::dispatch::Sync,
                        Stream = #http::payload::response::dispatch::Never, Bound = #bound>,
                    #future: #fiber::dope::core::executor::task::Fiber<'d,
                        Output = #output>,
                    #maker: ::core::marker::Copy + #env + ::core::ops::FnOnce((
                        <#request as #core::route::Own<'d, #in_type, #ranges>>::Ready,
                        &#env #state,
                        #fiber::dope::core::driver::schedule::clock::timer::Timer<'d>,
                    )) -> #future,
                });
                continue;
            }
            let actual =
                quote!(#fiber::manifold::runtime::TaskRoute<'d, #state, #in_type, #ranges>);
            routes.extend(quote!(#route: #actual,));
            let output = quote!(<#route as #actual>::Output);
            makers.extend(quote! {
                #future: #fiber::dope::core::executor::task::Fiber<'d,
                    Output = #output>,
                #maker: ::core::marker::Copy + #env + ::core::ops::FnOnce((
                    <<#route as #core::manifold::Route<#state>>::Request
                        as #core::route::Own<'d, #in_type, #ranges>>::Ready,
                    &#env #state,
                    #fiber::dope::core::driver::schedule::clock::timer::Timer<'d>,
                )) -> #future,
            });
        }
        (routes, makers)
    }

    pub(in crate::app::serve) fn outputs(
        &self,
    ) -> impl Iterator<Item = &'spec spec::Inline> + Clone {
        self.fibers
            .iter()
            .filter_map(|pair| pair.0.route.entry.inline.as_ref())
    }

    pub(in crate::app::serve) fn producers(
        &self,
    ) -> (
        impl Iterator<Item = &'a syn::Ident> + Clone,
        impl Iterator<Item = &'a syn::Ident> + Clone,
    ) {
        let fibers = self.fibers.iter();
        (
            fibers.clone().map(|pair| &pair.1.future),
            fibers.map(|pair| &pair.1.maker),
        )
    }
}

mod app;
pub(in crate::app) mod handle;

pub(in crate::app::serve) struct ProtocolPlan<'spec> {
    pub(in crate::app::serve) spec: &'spec spec::Spec,
    pub(in crate::app::serve) entries: Vec<RouteSpec<'spec, Mode<'spec>>>,
    pub(in crate::app::serve) duplex: duplex::Plan<'spec>,
    quotas: Vec<&'spec syn::Expr>,
}

impl<'spec> ProtocolPlan<'spec> {
    fn new(spec: &'spec spec::Spec) -> Self {
        let mut duplex = duplex::Plan::new(spec);
        let mut quotas = Vec::new();
        let mut task = 0;
        let mut producer = 0;
        let mut register = |capacity: Option<&'spec syn::Expr>| {
            let slot = task;
            task += 1;
            let quota = capacity.map(|capacity| {
                let index = quotas.len();
                quotas.push(capacity);
                index
            });
            TaskSpec { slot, quota }
        };
        let entries = spec
            .route_specs
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                let (kind, mode) = match &entry.mode {
                    spec::Mode::Sync => (spec::Kind::Sync, Mode::Sync),
                    spec::Mode::Fiber {
                        capacity,
                        body,
                        stream,
                    } => {
                        let pslot = producer;
                        producer += 1;
                        (
                            spec::Kind::Fiber,
                            Mode::Fiber {
                                task: register(capacity.as_ref()),
                                fiber: Fiber {
                                    stream: *stream,
                                    body,
                                    slot: pslot,
                                    future: spec.state_generics.ident(&format!("__F{pslot:04}")),
                                    maker: spec.state_generics.ident(&format!("__MK{pslot:04}")),
                                },
                            },
                        )
                    }
                    spec::Mode::Stream { capacity } => (
                        spec::Kind::Stream,
                        Mode::Stream {
                            task: register(if entry.method == Method::Head {
                                None
                            } else {
                                capacity.as_ref()
                            }),
                        },
                    ),
                    spec::Mode::Duplex { .. } => {
                        let family = duplex.register(entry);
                        (spec::Kind::Duplex, Mode::Duplex { family })
                    }
                };
                RouteSpec::new(index, entry, kind, mode)
            })
            .collect();
        Self {
            spec,
            entries,
            duplex,
            quotas,
        }
    }
}

pub(super) fn build(
    paths: &Paths,
    spec: &spec::Spec,
    h1: H1<'_>,
    entry: Option<&inputs::Serving>,
) -> syn::Result<proc_macro2::TokenStream> {
    let plan = ProtocolPlan::new(spec);
    let exec = Execution::new(paths, &plan);
    let surface = match h1 {
        H1::Available(clear) => Some(handle::H1Plan::new(paths, &plan, clear)),
        H1::Missing => None,
    };
    let defs = spec
        .route_specs
        .iter()
        .filter_map(|entry| entry.inline.as_ref())
        .map(|inline| inline.definition(paths, h1));
    let (body, run) = handle::build(paths, &plan, &exec, surface.as_ref(), entry)?;
    Ok(if entry.is_some() {
        quote::quote!({ #(#defs)* #body #run })
    } else {
        quote::quote!(#(#defs)* #body)
    })
}
