use crate::{
    app::{
        serve::{self, handle},
        spec::{self, Kind},
    },
    runtime::paths::Paths,
    types::Generics,
};
use handle::task::{body, h2::layout::incoming_definition};
use proc_macro2::{Ident, TokenStream};
use quote::{ToTokens, format_ident, quote};
use std::mem;
use syn::{parse::Parser, punctuated::Punctuated};

pub(super) enum Reset {
    Retire,
    Pending,
    Output { head: bool, duplex: bool },
    Discard,
    Abandon,
}

pub(super) struct Case {
    tag: Ident,
    pub(super) ty: TokenStream,
    pub(super) reset: Reset,
}

impl ToTokens for Case {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.tag.to_tokens(tokens);
    }
}

pub(super) struct Guard {
    pub(super) phases: [Case; 2],
    pub(super) head: TokenStream,
    pub(super) ty: TokenStream,
}

pub(super) struct Route<'a> {
    pub(super) item: &'a serve::RouteSpec<'a, serve::Mode<'a>>,
    pub(super) codec: TokenStream,
    pub(super) buffer: TokenStream,
    pub(super) schema: TokenStream,
    pub(super) head: TokenStream,
    pub(super) phases: [Case; 2],
    pub(super) guard: Option<Guard>,
    pub(super) fixed: Option<(Case, TokenStream)>,
}

pub(super) struct Input<'a> {
    pub(super) phase: Ident,
    pub(super) routes: Vec<Route<'a>>,
    pub(super) tail: Vec<Case>,
    pub(super) end: bool,
    pub(super) task: bool,
    pub(super) duplex: Option<[Case; 2]>,
}

impl Input<'_> {
    pub(super) fn cases(&self) -> impl Iterator<Item = &Case> {
        self.routes
            .iter()
            .flat_map(|route| {
                route
                    .guard
                    .iter()
                    .flat_map(|guard| &guard.phases)
                    .chain(&route.phases)
                    .chain(route.fixed.iter().map(|fixed| &fixed.0))
            })
            .chain(&self.tail)
            .chain(self.duplex.iter().flatten())
    }
}

pub(super) struct Products {
    pub(super) name: Ident,
    pub(super) scope: Generics,
    pub(super) defs: TokenStream,
}

impl Products {
    fn case(
        &mut self,
        tag: Ident,
        fields: TokenStream,
        body: TokenStream,
        reset: Reset,
    ) -> syn::Result<Case> {
        let fields = Punctuated::<syn::Type, syn::Token![,]>::parse_terminated.parse2(fields)?;
        let selected = self.scope.used_by(&fields, [], false);
        let decl = selected.declaration();
        let args = selected.application();
        let preds = &selected.predicates;
        let cond = (!preds.is_empty()).then(|| quote!(where #(#preds,)*));
        let name = format_ident!("{}{tag}", self.name);
        self.defs.extend(quote!(type #name #decl #cond = #body;));
        Ok(Case {
            tag,
            ty: quote!(#name #args),
            reset,
        })
    }
}

fn request_cases<'a>(
    prods: &mut Products,
    paths: &Paths,
    spec: &spec::Spec,
    item: &'a serve::RouteSpec<'a, serve::Mode<'a>>,
    phase: &Ident,
) -> syn::Result<Route<'a>> {
    let core = &paths.core;
    let http = &paths.http;
    let h2 = &paths.h2;
    let name = &item.prepared;
    let state = spec.state.ty();
    let schema = item
        .entry
        .schema(paths, state, &spec.state_generics.lifetime("env"));
    let inline = quote!(::core::convert::Infallible);
    let fiber = item.kind == Kind::Fiber;
    let duplex = item.kind == Kind::Duplex;
    let codec = body::codec(paths, &schema, &inline, &inline, item.kind, false);
    let buffer = if fiber {
        quote!(<#codec as #core::body::flow::raw::Codec<'d>>::Buffer)
    } else {
        codec.clone()
    };
    let response = quote!(::core::mem::MaybeUninit<#h2::server::response::Head<'d>>);
    let id = quote!(#http::request::Id<'d>);
    let mut pair = |guarded: bool, head: &TokenStream, names: [&str; 2]| {
        let owned = !guarded && fiber;
        let prefix = if owned { &id } else { &response };
        let mut case = |suffix: &str, done: bool| {
            let tag = format_ident!("{name}{suffix}");
            if duplex {
                let body = quote!(#h2::conn::event::raw::Buf<'d>);
                return prods.case(
                    tag,
                    quote!(#prefix, #head, bool, #body),
                    quote!(#h2::server::response::opening::raw::Duplex<'d,#phase,#head,#body>),
                    Reset::Discard,
                );
            }
            let (stage, account) = if !done {
                (quote!(Open), quote!(Credit))
            } else if owned {
                (quote!(Finished), quote!(Credit))
            } else if guarded {
                (quote!(Buffered), quote!(Credit))
            } else {
                (quote!(Buffered), quote!(Parts))
            };
            let source = if owned { &codec } else { &buffer };
            let body = quote!(#core::body::flow::raw::Receiver<'d,#source,#inline,#inline,#core::body::admit::#stage,
                <#buffer as #core::body::flow::raw::Buffer<'d>>::#account>);
            let reset = if done && !guarded && !fiber {
                Reset::Discard
            } else {
                Reset::Abandon
            };
            prods.case(
                tag,
                quote!(#prefix,#head,#body),
                quote!(#core::decode::raw::Buffered<#phase,#head,#body,#prefix>),
                reset,
            )
        };
        Ok::<_, syn::Error>([case(names[0], false)?, case(names[1], true)?])
    };
    let guard = if let Some(ty) = handle::guard_type(&item.entry.guards) {
        let head = quote!(#core::request::raw::Parsed<
            #core::request::raw::Head<#http::field::metadata::section::storage::Bytes,
                <#schema as #core::route::Schema>::Frame>, #schema>);
        Some(Guard {
            phases: pair(true, &head, ["GuardedOpen", "GuardedClosed"])?,
            head,
            ty,
        })
    } else {
        None
    };
    let (head, done) = if fiber {
        (
            quote!(<#schema as #core::route::Own<'d,#inline,#inline>>::Fields),
            "Build",
        )
    } else {
        (
            quote!(<<#schema as #core::route::Schema>::Head as
            #core::request::Projection<#schema>>::Data<#http::field::metadata::section::storage::Bytes>),
            if duplex { "Closed" } else { "Ready" },
        )
    };
    let phases = pair(false, &head, ["Open", done])?;
    let fixed = if matches!(&item.mode, serve::Mode::Fiber { fiber, .. } if !fiber.stream) {
        let output = match &item.entry.inline {
            Some(inline) => {
                let ty = &inline.output;
                quote!(#ty)
            }
            None => {
                let fiber = &paths.fiber;
                let route = &item.entry.route;
                quote!(<#route as #fiber::manifold::runtime::TaskRoute<'d,#state,#inline,#inline,>>::Output)
            }
        };
        let case = prods.case(
            format_ident!("{name}Fixed"),
            quote!(#id,#output),
            quote!(#core::manifold::task::Fixed<'d,#phase,#output>),
            Reset::Output {
                head: false,
                duplex: false,
            },
        )?;
        Some((case, output))
    } else {
        None
    };
    Ok(Route {
        item,
        codec,
        buffer,
        schema,
        head,
        phases,
        guard,
        fixed,
    })
}

pub(super) fn task_input<'a>(
    paths: &Paths,
    context: &handle::Context<'_, 'a, '_>,
) -> syn::Result<(Input<'a>, TokenStream, TokenStream)> {
    let spec = context.plan.spec;
    let core = &paths.core;
    let http = &paths.http;
    let h2 = &paths.h2;
    let fiber = &paths.fiber;
    let state = spec.state.ty();
    let entries = &context.plan.entries;
    let scope = spec.driver_scope(entries.iter().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = scope.arguments();
    let outputs = context.exec.outputs().map(|inline| &inline.output);
    let outputs = quote!(#(#outputs,)*);
    let bounds = spec.scope_bounds(paths, &scope, entries.iter().map(|item| item.entry));
    let source_b = entries.iter().filter(|item| item.kind == spec::Kind::Fiber).map(|item| {
        if let Some(inline) = &item.entry.inline {
            let request = &inline.request;
            quote!(#request: #core::route::Own<'d, ::core::convert::Infallible, ::core::convert::Infallible>,)
        } else {
            let route = &item.entry.route;
            quote!(#route: #fiber::manifold::runtime::TaskRoute<
                'd, #state, ::core::convert::Infallible, ::core::convert::Infallible>,)
        }
    });
    let end = entries.iter().any(|item| item.is_streaming());
    let task = entries
        .iter()
        .any(|item| matches!(&item.mode, serve::Mode::Fiber { fiber, .. } if fiber.stream));
    let duplex = entries
        .iter()
        .any(|item| item.kind == Kind::Duplex && !item.entry.mode.is_upgrade());
    let session = duplex.then(|| context.plan.duplex.ty(paths, true));
    let bound = session
        .as_ref()
        .map(|ty| quote!(#ty: #core::duplex::Session<'d>,));
    let mut params: syn::Generics = syn::parse2(quote!(<#(#lives,)* #(#params,)* #outputs>))?;
    params.where_clause = Some(syn::parse2(quote!(where #bounds #(#source_b)* #bound))?);
    let name = format_ident!("{}H2Incoming", spec.name);
    let phase = format_ident!("{name}Phase");
    let ty = quote!(#name<#(#lives,)* #args #outputs>);
    let mut prods = Products {
        name,
        scope: Generics::new(params),
        defs: TokenStream::new(),
    };
    let routes = entries
        .iter()
        .map(|item| request_cases(&mut prods, paths, spec, item, &phase))
        .collect::<syn::Result<_>>()?;
    let preds = mem::take(&mut prods.scope.predicates);
    let state = quote!(#core::manifold::task::response::State);
    let mut tail = vec![
        prods.case(
            format_ident!("Status"),
            quote!(#http::payload::response::status::Code),
            quote!(#h2::server::response::raw::Status<#phase>),
            Reset::Retire,
        )?,
        prods.case(
            format_ident!("Head"),
            quote!(#h2::server::response::Head<'d>),
            quote!(#h2::server::response::raw::HeadLayout<'d,#phase>),
            Reset::Output {
                head: true,
                duplex: false,
            },
        )?,
        prods.case(
            format_ident!("Body"),
            quote!(#h2::server::response::raw::Pending<'d>,#state),
            quote!(#h2::server::response::raw::BodyLayout<'d,#phase,#state>),
            Reset::Pending,
        )?,
    ];
    for (tag, needed) in [("End", end), ("Task", task)] {
        if needed {
            tail.push(prods.case(
                format_ident!("{tag}"),
                TokenStream::new(),
                quote!(#phase),
                Reset::Retire,
            )?);
        }
    }
    prods.scope.predicates = preds;
    let duplex = if let Some(session) = session {
        let data = quote!(#core::duplex::input::State<'d,#session,#h2::conn::event::raw::Buf<'d>>);
        let mut case = |tag: &str, head| {
            prods.case(
                format_ident!("{tag}"),
                quote!(#data),
                quote!(#h2::server::response::active::raw::DuplexState<#phase,#data>),
                Reset::Output { head, duplex: true },
            )
        };
        Some([case("DuplexHead", true)?, case("Duplex", false)?])
    } else {
        None
    };
    let input = Input {
        phase,
        routes,
        tail,
        end,
        task,
        duplex,
    };
    let def = incoming_definition(paths, context, &input, &ty, prods);
    Ok((input, ty, def))
}
