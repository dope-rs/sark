use proc_macro2::{Literal, TokenStream};
use quote::{format_ident, quote};

use crate::{
    app::{
        inputs,
        serve::{
            self,
            bounds::{Bounds, Http},
            duplex, flat,
            handle::{
                self,
                h1::route,
                head,
                task::body::{Body, Phase},
            },
        },
    },
    runtime::paths::Paths,
};

pub(in crate::app::serve) struct H1Plan<'source, 'spec> {
    pub(in crate::app::serve) cleartext: Option<&'source TokenStream>,
    pub(in crate::app::serve) source: &'source serve::ProtocolPlan<'spec>,
    pub(in crate::app::serve) stamp: TokenStream,
    pub(in crate::app::serve) egress: Egress,
    pub(in crate::app::serve) state: State,
    pub(in crate::app::serve) calls: Bounds,
}

pub(in crate::app::serve) struct Egress {
    pub(super) frame: TokenStream,
    pub(in crate::app::serve) output: TokenStream,
    pub(in crate::app::serve) mode: TokenStream,
    pub(super) pending: Option<TokenStream>,
}

pub(in crate::app::serve) struct State {
    inputs: Vec<Layouts>,
    initial: TokenStream,
    pub(super) cancel: TokenStream,
    pub(in crate::app::serve) definition: TokenStream,
    pub(in crate::app::serve) ty: TokenStream,
    pub(in crate::app::serve) bounds: TokenStream,
}

#[derive(Default)]
pub(super) struct Layouts {
    pub(super) codec: TokenStream,
    pub(super) input: [TokenStream; 2],
    pub(super) work: [TokenStream; 2],
    pub(super) finish: TokenStream,
    pub(super) buffered: TokenStream,
    pub(super) waits: [Option<Wait>; 6],
}

#[derive(Clone, Copy)]
pub(super) enum Wait {
    Input(bool),
    Work(bool),
    Finish(bool),
}

impl Layouts {
    fn new(item: &serve::RouteSpec<'_, serve::Mode<'_>>, upgrade: bool) -> Self {
        let mut row = Self::default();
        if !upgrade {
            let fixed = !item.is_bodyless();
            let task = match &item.mode {
                serve::Mode::Fiber { fiber, .. } => Some(fiber.body),
                _ => None,
            };
            let work = matches!(task, Some(inputs::Body::Json));
            let finish = work || matches!(task, Some(inputs::Body::Contiguous));
            row.finish = quote!(());
            row.waits = [
                fixed.then_some(Wait::Input(true)),
                Some(Wait::Input(false)),
                finish.then_some(Wait::Finish(false)),
                (fixed && work).then_some(Wait::Work(true)),
                work.then_some(Wait::Work(false)),
                task.is_some().then_some(Wait::Finish(true)),
            ];
        }
        row
    }
}

fn tag_test(tags: &[usize], count: usize) -> TokenStream {
    if tags.is_empty() {
        return quote!(false);
    }
    if tags.len() == count {
        return quote!(self.0.tag() != 0);
    }
    let patterns = tags.chunk_by(|a, b| a + 1 == *b).map(|run| {
        let mut values = run.iter().copied().map(Literal::usize_unsuffixed);
        let first = values.next();
        match values.next_back() {
            Some(last) => quote!(#first..=#last),
            None => quote!(#first),
        }
    });
    quote!(::core::matches!(self.0.tag(), #(#patterns)|*))
}

impl State {
    fn new(paths: &Paths, plan: &serve::ProtocolPlan<'_>) -> Self {
        let spec = plan.spec;
        let core = &paths.core;
        let h1 = &paths.h1;
        let symbols = &spec.state_generics;
        let state = spec.state.ty();
        let [query_i, query_c, query_f] =
            symbols.lives(["__query_input", "__query_cursor", "__query_fresh"]);
        let wire = quote!(&#query_i mut #core::o3::buffer::bytes::window::Cursor<
            #query_c, #query_f, { #h1::wire::recv::BODY_CAPACITY }
        >);
        let source = quote!(#core::http::h1::head::line::Request<#wire>);
        let name = format_ident!("__{}H1State", spec.name);
        let mut bounds = Vec::new();
        let mut inputs = Vec::with_capacity(plan.entries.len());
        let mut count = 0;
        let policy = head::policy_ty(spec, &plan.entries);
        for (index, item) in plan.entries.iter().enumerate() {
            let upgrade = item.entry.mode.is_upgrade();
            let row = Layouts::new(item, upgrade);
            count += row.waits.iter().flatten().count();
            inputs.push(row);
            let request = &item.schema;
            if let serve::Mode::Fiber { fiber, .. } = &item.mode {
                let codec = match &fiber.body {
                    inputs::Body::Discarded => Some(quote!(())),
                    inputs::Body::Segmented => Some(quote!(#core::body::Segmented)),
                    inputs::Body::Json | inputs::Body::Contiguous => None,
                };
                if let Some(codec) = codec {
                    let bound = quote!(#request: #core::route::Own<'d, Codec = #codec>,);
                    bounds.push(bound);
                }
            }
            if !upgrade
                && item.entry.request.query
                && item
                    .entry
                    .inline
                    .as_ref()
                    .is_none_or(|inline| symbols.is_used_by([&inline.request]))
            {
                bounds.push(quote! {
                    for<#query_i, #query_c, #query_f> #source:
                        ::core::borrow::Borrow<
                            <<#request as #core::route::Schema>::Query
                                as #core::route::field::query::Fields<#request>>::Input<
                                    #source, #core::http::h1::head::line::Parts,
                                >,
                        >,
                });
            }
            let (line, binding) = route::input(paths, request, item.entry, &policy, index);
            let project = route::projection(paths, request, upgrade);
            let storage = route::storage(paths, request, &line, &project);
            if upgrade {
                bounds.push(quote! {
                    <#request as #core::route::Schema>::Head:
                        #core::request::Read<#request>,
                });
            } else {
                let check = handle::guard_type(&item.entry.guards).map(|guard| {
                    quote! {
                        #storage::Source: #h1::session::Check<
                            'd, #state, #guard, &'static #core::http::method::Method,
                        >,
                    }
                });
                bounds.push(quote! {
                    #project: #h1::wire::read::Storage<#request, #line>,
                    for<#query_i, #query_c, #query_f>
                        #source:
                        #h1::session::serve::ReadHead<
                            #query_i, #query_c, #query_f, #binding, #project,
                            Wire = #wire,
                            Head = #source,
                        >,
                    #check
                });
            }
        }
        let bounds = quote!(#(#bounds)*);
        if count == 0 {
            return Self {
                inputs,
                initial: quote!(#name),
                cancel: TokenStream::new(),
                definition: quote! {
                    pub struct #name;
                    impl #h1::session::Request for #name {
                        type Empty<'s> = ();
                        fn has_input(&self) -> bool { false }
                        fn has_work(&self) -> bool { false }
                    }
                },
                ty: quote!(#name),
                bounds,
            };
        }
        let slot = quote!(#core::o3::mem::slot);
        let tag = serve::tag_repr(count);
        let mut input_v = Vec::new();
        let mut work_v = Vec::new();
        let mut leaves = Vec::with_capacity(count);
        let [request, life, selected] = symbols.idents(["request", "lifecycle", "__selected"]);
        let mut cancel = Vec::with_capacity(count);
        for (item, row) in plan.entries.iter().zip(&mut inputs) {
            let task = match &item.mode {
                serve::Mode::Fiber { fiber, .. } => Some(fiber.body),
                _ => None,
            };
            let mut open = [const { None }; 2];
            for wait in row.waits.into_iter().flatten() {
                let path = flat::path(&slot, leaves.len(), count);
                let ordinal = leaves.len() + 1;
                if !matches!(wait, Wait::Input(_)) {
                    work_v.push(ordinal);
                }
                let (layout, method) = match wait {
                    Wait::Input(fixed) | Wait::Work(fixed) => {
                        let i = usize::from(fixed);
                        input_v.push(ordinal);
                        if matches!(wait, Wait::Input(_)) {
                            row.input[i] = path.clone();
                        }
                        row.work[i] = path;
                        let layout = open[i].get_or_insert_with(|| {
                            let stage = if task.is_some() {
                                Body::Receiving(Phase::Open)
                            } else {
                                Body::Buffered(Phase::Open)
                            };
                            let (layout, codec) =
                                stage.h1_product(paths, symbols, &item.schema, task, fixed);
                            if !fixed {
                                row.codec = codec;
                            }
                            layout
                        });
                        let method = if matches!(task, None | Some(inputs::Body::Discarded)) {
                            quote!(cancel)
                        } else {
                            quote!(cancel_open)
                        };
                        (layout.clone(), method)
                    }
                    Wait::Finish(buffered) => {
                        let (stage, method) = if buffered {
                            row.buffered = path;
                            (Body::BufferedFinish, quote!(cancel_buf))
                        } else {
                            row.finish = quote!((#path,));
                            (Body::Receiving(Phase::Finished), quote!(cancel_task))
                        };
                        let (layout, _) =
                            stage.h1_product(paths, symbols, &item.schema, task, false);
                        (layout, method)
                    }
                };
                leaves.push(layout);
                cancel
                    .push(quote!(#h1::session::serve::Input::#method(#selected.withdraw(), #life)));
            }
        }
        let shape = flat::shape(&slot, &leaves);
        let cancel = flat::dispatch(&quote!(#core::o3::base::Either), &selected, &cancel);
        let input_t = tag_test(&input_v, count);
        let work_t = tag_test(&work_v, count);
        let sum = quote!(#slot::Sum<S, #tag>);
        let def = quote! {
            pub struct #name<S: #slot::Shape>(#sum);
            impl<S: #slot::Shape> #h1::session::Request for #name<S> {
                type Empty<'s> = #slot::Empty<'s, S, #tag> where Self: 's;
                fn has_input(&self) -> bool { #input_t }
                fn has_work(&self) -> bool { #work_t }
            }
        };
        Self {
            inputs,
            initial: quote!(#name(::core::default::Default::default())),
            cancel: quote! {
                if let ::core::result::Result::Ok(#selected) = #request.0.edit() {
                    #cancel
                }
            },
            definition: def,
            ty: quote!(#name<#shape>),
            bounds,
        }
    }
}

impl<'source, 'spec> H1Plan<'source, 'spec> {
    pub(in crate::app::serve) fn new(
        paths: &Paths,
        plan: &'source serve::ProtocolPlan<'spec>,
        clear: Option<&'source TokenStream>,
    ) -> Self {
        let upgrade = plan.duplex.upgrade;
        let duplex = plan.duplex.state();
        let clock = plan.spec.state_generics.lifetime("clock");
        let core = &paths.core;
        let stamp = duplex.stamp(
            quote!(&#clock #core::http::field::date::Clock),
            duplex.retention(paths),
            upgrade.then(|| quote!(::std::vec::Vec<::core::primitive::u8>)),
        );
        let frame = if plan.tasks.bodies {
            let h1 = &paths.h1;
            quote!(<#core::http::payload::response::dispatch::chunk::Chunk<'d> as #h1::session::output::Encode>::Frame)
        } else {
            quote!(::core::convert::Infallible)
        };
        let fiber = &paths.fiber;
        let gzip = quote!(#core::http::payload::compress::Gzip);
        let output = quote!(#fiber::dope::net::link::egress::data::Content<'d, #frame, #core::o3::buffer::pool::Fixed<
            { #gzip::SLOTS.get() }, { #gzip::CAPACITY.get() }
        >>);
        let bound = if clear.is_some() || matches!(duplex, duplex::State::Enabled) {
            &quote!(#core::o3::buffer::resident::bound::Unbounded)
        } else {
            &plan.egress
        };
        let mode = quote!(#fiber::dope::manifold::network::conn::egress::exec::Guaranteed<#bound>);
        let pending = plan.tasks.bodies.then(
            || quote!(#fiber::dope::manifold::network::conn::egress::NonEmpty<#output, #bound>),
        );
        let state = State::new(paths, plan);
        Self {
            cleartext: clear,
            calls: Http::One.bounds(paths, plan),
            stamp,
            egress: Egress {
                frame,
                output,
                mode,
                pending,
            },
            source: plan,
            state,
        }
    }

    pub(super) fn connection(&self, paths: &Paths, prefix: TokenStream) -> TokenStream {
        let h1 = &paths.h1;
        let state = &self.state.initial;
        quote! {
            #h1::session::Conn {
                recv: ::core::default::Default::default(),
                prefix: #prefix,
                receive: ::core::default::Default::default(),
                state: #state,
                response: #h1::session::output::Response {
                    active: ::core::default::Default::default(),
                    session: ::core::default::Default::default(),
                    reason: ::core::option::Option::None,
                    connection: #h1::wire::head::Connection::KeepAlive,
                },
                transitions: ::core::default::Default::default(),
            }
        }
    }

    pub(super) fn heads(
        &self,
    ) -> impl Iterator<
        Item = (
            usize,
            &serve::RouteSpec<'spec, serve::Mode<'spec>>,
            &Layouts,
        ),
    > {
        self.source
            .entries
            .iter()
            .zip(&self.state.inputs)
            .enumerate()
            .map(|(index, (item, row))| (index, item, row))
    }
}
