use self::{bounds::Schema, handle::decode};
use crate::{
    app::{inputs, route::Method, spec},
    runtime::{H1, paths::Paths},
};

mod bounds;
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
    pub(in crate::app::serve) mode: M,
    prepared: syn::Ident,
    schema: proc_macro2::TokenStream,
    bound: proc_macro2::TokenStream,
}

impl<'a, M> RouteSpec<'a, M> {
    fn new(
        index: usize,
        entry: &'a spec::Entry,
        mode: M,
        (schema, bound): (proc_macro2::TokenStream, proc_macro2::TokenStream),
    ) -> Self {
        Self {
            entry,
            mode,
            prepared: quote::format_ident!("R{index:04}"),
            schema,
            bound,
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
    queued: Vec<Task<'a, 'spec>>,
    storage: proc_macro2::TokenStream,
    ctors: proc_macro2::TokenStream,
    fibers: Vec<(Task<'a, 'spec>, &'a Fiber<'spec>)>,
    slab_bounds: Vec<proc_macro2::TokenStream>,
}

impl<'a, 'spec> Execution<'a, 'spec> {
    fn new(paths: &Paths, plan: &'a ProtocolPlan<'spec>) -> Self {
        let spec = plan.spec;
        let l_env = &plan.env;
        let ns_fiber = &paths.fiber;
        let mut queued = Vec::new();
        let clauses = &spec.state_generics.predicates;
        let mut storage = quote::quote!(#(#clauses,)*);
        let mut ctors = storage.clone();
        let mut fibers = Vec::new();
        let mut slabs = Vec::new();
        for route in &plan.entries {
            let task = match &route.mode {
                Mode::Sync => continue,
                Mode::Duplex { .. } => {
                    ctors.extend([route.bound.clone()]);
                    continue;
                }
                Mode::Fiber { task: spec, fiber } => {
                    let task = Task::new(route, spec);
                    let future = &fiber.future;
                    slabs.push(quote::quote! {
                        #future: #ns_fiber::dope_fiber::task::Fiber<'d> + #l_env,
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
            };
            ctors.extend([route.bound.clone()]);
            storage.extend([route.bound.clone()]);
            if matches!(route.mode, Mode::Fiber { .. }) || route.entry.method != Method::Head {
                queued.push(task);
            }
        }
        Self {
            queued,
            storage,
            ctors,
            fibers,
            slab_bounds: slabs,
        }
    }

    pub(in crate::app::serve) fn fibers(&self) -> &[(Task<'a, 'spec>, &'a Fiber<'spec>)] {
        &self.fibers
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
    schema: Schema,
    env: syn::Lifetime,
    pub(in crate::app::serve) entries: Vec<RouteSpec<'spec, Mode<'spec>>>,
    pub(in crate::app::serve) duplex: duplex::Plan<'spec>,
    quotas: Vec<&'spec syn::Expr>,
    tasks: Tasks,
    egress: proc_macro2::TokenStream,
}

struct Tasks {
    bodies: bool,
    streams: bool,
}

impl<'spec> ProtocolPlan<'spec> {
    fn new(paths: &Paths, spec: &'spec spec::Spec) -> Self {
        let mut duplex = duplex::Plan::new(spec);
        let mut quotas = Vec::new();
        let mut task = 0;
        let mut bodies = false;
        let mut streams = false;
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
        let env = spec.state_generics.lifetime("env");
        let entries = spec
            .route_specs
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                let mode = match &entry.mode {
                    spec::Mode::Sync => Mode::Sync,
                    spec::Mode::Fiber {
                        capacity,
                        body,
                        stream,
                    } => {
                        streams |= *stream;
                        bodies |= *stream && entry.method != Method::Head;
                        let pslot = producer;
                        producer += 1;
                        let [future, maker] = spec
                            .state_generics
                            .idents([&format!("__F{pslot:04}"), &format!("__MK{pslot:04}")]);
                        Mode::Fiber {
                            task: register(capacity.as_ref()),
                            fiber: Fiber {
                                stream: *stream,
                                body,
                                slot: pslot,
                                future,
                                maker,
                            },
                        }
                    }
                    spec::Mode::Stream { capacity } => Mode::Stream {
                        task: register(if entry.method == Method::Head {
                            None
                        } else {
                            bodies = true;
                            capacity.as_ref()
                        }),
                    },
                    spec::Mode::Duplex { .. } => Mode::Duplex {
                        family: duplex.register(entry),
                    },
                };
                RouteSpec::new(
                    index,
                    entry,
                    mode,
                    entry.schema(paths, spec.state.ty(), &env),
                )
            })
            .collect::<Vec<_>>();
        Self {
            spec,
            tasks: Tasks { bodies, streams },
            egress: decode::egress(paths, spec, &entries),
            schema: Schema::new(paths, spec, &entries),
            env,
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
) -> proc_macro2::TokenStream {
    let plan = ProtocolPlan::new(paths, spec);
    let exec = Execution::new(paths, &plan);
    let surface = match h1 {
        H1::Available(clear) => Some(handle::H1Plan::new(paths, &plan, clear)),
        H1::Missing => None,
    };
    let defs = spec
        .route_specs
        .iter()
        .filter_map(|entry| entry.inline.as_ref())
        .map(|inline| inline.definition(paths));
    let (body, run) = handle::build(paths, &plan, &exec, surface.as_ref(), entry);
    if entry.is_some() {
        quote::quote!({ #(#defs)* #body #run })
    } else {
        quote::quote!(#(#defs)* #body)
    }
}
