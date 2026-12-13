use crate::{
    app::{
        serve::{self, handle},
        spec::{self, Kind},
    },
    runtime::paths::Paths,
};
use handle::task::{body, h2::layout::incoming_definition};
use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};

pub(super) struct Guard {
    pub(super) open: Ident,
    pub(super) done: Option<Ident>,
    pub(super) head: TokenStream,
    pub(super) ty: TokenStream,
}

pub(super) struct Route<'a> {
    pub(super) item: &'a serve::RouteSpec<'a, serve::Mode<'a>>,
    pub(super) codec: TokenStream,
    pub(super) buffer: TokenStream,
    pub(super) head: TokenStream,
    pub(super) open: Ident,
    pub(super) done: Option<Ident>,
    pub(super) guard: Option<Guard>,
    pub(super) fixed: Option<(Ident, TokenStream, Ident)>,
}

pub(super) struct Input<'a> {
    pub(super) phase: Ident,
    pub(super) routes: Vec<Route<'a>>,
    pub(super) charged: Vec<Ident>,
    pub(super) end: bool,
    pub(super) task: bool,
    pub(super) duplex: Option<TokenStream>,
}

fn request_cases<'a>(
    variants: &mut TokenStream,
    charged: &mut Vec<Ident>,
    origin: &Ident,
    paths: &Paths,
    spec: &spec::Spec,
    item: &'a serve::RouteSpec<'a, serve::Mode<'a>>,
) -> Route<'a> {
    let core = &paths.core;
    let h2 = &paths.h2;
    let name = &item.prepared;
    let schema = &item.schema;
    let inline = quote!(::core::convert::Infallible);
    let fiber = item.kind == Kind::Fiber;
    let codec = body::codec(paths, schema, &inline, &inline, item.kind);
    let buffer = if fiber {
        quote!(<#codec as #core::body::flow::Codec<'d>>::Buffer)
    } else {
        codec.clone()
    };
    let id = quote!(#core::request::Id<'d>);
    let mut pair = |head: &TokenStream, guarded: bool| {
        let open = if guarded {
            format_ident!("{name}GOpen")
        } else {
            format_ident!("{name}Open")
        };
        if item.kind == Kind::Duplex {
            variants.extend(quote! {
                #open(#h2::server::response::opening::Duplex<#head,#h2::conn::event::Buf<'d>>),
            });
            return (open, None);
        }
        let (done, prefix, source, stage) = if guarded {
            (
                format_ident!("{name}GEnd"),
                quote!(()),
                &buffer,
                quote!(Buffered),
            )
        } else if fiber {
            (
                format_ident!("{name}Build"),
                id.clone(),
                &codec,
                quote!(Finished),
            )
        } else {
            (
                format_ident!("{name}Ready"),
                quote!(()),
                &buffer,
                quote!(Buffered),
            )
        };
        for (variant, stage, owned) in [
            (&open, quote!(Open), true),
            (&done, stage, guarded || fiber),
        ] {
            let product = quote!(#core::o3::mem::slot::Product<(),#prefix,#head,
                #core::body::flow::Receiver<'d,#source,#inline,#inline,#core::body::admit::#stage>>);
            if owned {
                charged.push(variant.clone());
                variants.extend(quote!(#variant(#core::body::credit::Loan<#product,#origin>),));
            } else {
                variants.extend(quote!(#variant(#product),));
            }
        }
        (open, Some(done))
    };
    let guard = handle::guard_type(&item.entry.guards).map(|ty| {
        let head = quote!(#core::request::binding::Parsed<
            #core::request::binding::Head<#core::http::field::metadata::section::storage::Bytes,
                <#schema as #core::route::Schema>::Frame>, #schema>);
        let (open, done) = pair(&head, true);
        Guard {
            open,
            done,
            head,
            ty,
        }
    });
    let head = if fiber {
        quote!(<#schema as #core::route::Own<'d,#inline,#inline>>::Fields)
    } else {
        quote!(<<#schema as #core::route::Schema>::Head as
            #core::request::Projection<#schema>>::Data<#core::http::field::metadata::section::storage::Bytes>)
    };
    let (open, done) = pair(&head, false);
    let fixed = if let serve::Mode::Fiber { fiber, task } = &item.mode
        && !fiber.stream
    {
        let output = match &item.entry.inline {
            Some(inline) => {
                let ty = &inline.output;
                quote!(#ty)
            }
            None => {
                let fiber = &paths.fiber;
                let route = &item.entry.route;
                let state = spec.state.ty();
                quote!(<#route as #fiber::manifold::runtime::TaskRoute<'d,#state,#inline,#inline>>::Output)
            }
        };
        let variant = format_ident!("{name}Fixed");
        variants.extend(quote!(#variant(#id,#output),));
        let (case, _) = serve::Task::new(item, task).future(spec);
        Some((variant, output, case))
    } else {
        None
    };
    Route {
        item,
        codec,
        buffer,
        head,
        open,
        done,
        guard,
        fixed,
    }
}

pub(super) fn task_input<'a>(
    paths: &Paths,
    context: &handle::Context<'_, 'a, '_>,
) -> (Input<'a>, TokenStream, TokenStream) {
    let spec = context.plan.spec;
    let core = &paths.core;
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
    let source_b = entries.iter().filter(|item| item.kind == Kind::Fiber).map(|item| {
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
    let session = entries
        .iter()
        .any(|item| item.kind == Kind::Duplex && !item.entry.mode.is_upgrade())
        .then(|| context.plan.duplex.ty(paths, true));
    let bound = session
        .as_ref()
        .map(|ty| quote!(#ty: #core::manifold::duplex::Session<'d>,));
    let decl = quote!(#(#lives,)* #(#params,)* #outputs);
    let preds = quote!(where #bounds #(#source_b)* #bound);
    let [phase, origin] = spec.state_generics.idents(["__H2Row", "__Origin"]);
    let mut charged = Vec::new();
    let mut variants = TokenStream::new();
    let routes = entries
        .iter()
        .map(|item| request_cases(&mut variants, &mut charged, &origin, paths, spec, item))
        .collect();
    let duplex = session
        .map(|session| quote!(#core::manifold::duplex::input::State<'d,#session,#h2::conn::event::Buf<'d>>));
    let arg = (!charged.is_empty()).then_some(&origin);
    let ty = quote!(#phase<#(#lives,)* #args #outputs #arg>);
    let input = Input {
        phase,
        routes,
        charged,
        end,
        task,
        duplex,
    };
    let def = incoming_definition(paths, context, &input, &ty, &decl, &preds, variants);
    (input, ty, def)
}
