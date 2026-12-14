use crate::{
    app::{
        serve::{self, bounds::Schema, handle},
        spec,
    },
    runtime::paths::Paths,
};
use handle::task::{body, h2::layout::incoming_definition};
use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};

pub(super) struct Row {
    pub(super) case: usize,
    pub(super) open: Ident,
    pub(super) done: Option<Ident>,
    pub(super) head: TokenStream,
}

pub(super) struct Guard {
    pub(super) row: Row,
    pub(super) ty: TokenStream,
}

pub(super) struct Route<'a> {
    pub(super) item: &'a serve::RouteSpec<'a, serve::Mode<'a>>,
    pub(super) codec: TokenStream,
    pub(super) buffer: TokenStream,
    pub(super) row: Row,
    pub(super) guard: Option<Guard>,
    pub(super) fixed: Option<(Ident, TokenStream, Ident)>,
}

pub(super) struct Input<'a> {
    pub(super) phase: Ident,
    pub(super) routes: Vec<Route<'a>>,
    pub(super) charged: Vec<Ident>,
    pub(super) duplex: Option<TokenStream>,
}

pub(super) struct Variant(pub(super) Ident, pub(super) TokenStream);

#[derive(Default)]
struct Rows {
    variants: TokenStream,
    charged: Vec<Ident>,
    phases: Vec<(Variant, Option<Variant>)>,
}

fn request_cases<'a>(
    rows: &mut Rows,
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
    let fiber = matches!(item.mode, serve::Mode::Fiber { .. });
    let codec = body::codec(paths, schema, &inline, &inline, fiber);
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
        let case = rows.phases.len();
        if matches!(item.mode, serve::Mode::Duplex { .. }) {
            let ty =
                quote!(#h2::server::response::opening::Duplex<#head,#h2::conn::event::Buf<'d>>);
            rows.variants.extend(quote!(#open(#ty),));
            rows.phases.push((Variant(open.clone(), ty), None));
            return (case, open, None);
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
        let [active, end] = [
            (&open, quote!(Open), true),
            (&done, stage, guarded || fiber),
        ].map(|(variant, stage, owned)| {
            let product = quote!(#core::o3::mem::slot::Product<(),#prefix,#head,
                #core::body::flow::Receiver<'d,#source,#inline,#inline,#core::body::admit::#stage>>);
            let ty = if owned {
                rows.charged.push(variant.clone());
                quote!(#core::body::credit::Loan<#product,#origin>)
            } else {
                product
            };
            rows.variants.extend(quote!(#variant(#ty),));
            Variant(variant.clone(), ty)
        });
        rows.phases.push((active, Some(end)));
        (case, open, Some(done))
    };
    let guard = handle::guard_type(&item.entry.guards).map(|ty| {
        let head = quote!(#core::request::binding::Parsed<
            #core::request::binding::Head<#core::http::field::metadata::section::storage::Bytes,
                <#schema as #core::route::Schema>::Frame>, #schema>);
        let (case, open, done) = pair(&head, true);
        Guard {
            row: Row {
                case,
                open,
                done,
                head,
            },
            ty,
        }
    });
    let head = if fiber {
        quote!(<#schema as #core::route::Own<'d,#inline,#inline>>::Fields)
    } else {
        quote!(<<#schema as #core::route::Schema>::Head as
            #core::request::Projection<#schema>>::Data<#core::http::field::metadata::section::storage::Bytes>)
    };
    let (case, open, done) = pair(&head, false);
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
        rows.variants.extend(quote!(#variant(#id,#output),));
        let (case, _) = serve::Task::new(item, task).future(spec);
        Some((variant, output, case))
    } else {
        None
    };
    Route {
        item,
        codec,
        buffer,
        row: Row {
            case,
            open,
            done,
            head,
        },
        guard,
        fixed,
    }
}

pub(super) fn task_input<'a>(
    paths: &Paths,
    context: &handle::Context<'_, 'a, '_>,
    sources: &TokenStream,
) -> (Input<'a>, TokenStream, TokenStream) {
    let spec = context.plan.spec;
    let core = &paths.core;
    let h2 = &paths.h2;
    let entries = &context.plan.entries;
    let scope = spec.driver_scope(entries.iter().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = scope.arguments();
    let outputs = context.exec.outputs().map(|inline| &inline.output);
    let outputs = quote!(#(#outputs,)*);
    let bounds = Schema::requests(&scope, entries.iter());
    let session = context.sessions.mux.ty.as_ref();
    let bound = session.map(|ty| quote!(#ty: #core::manifold::duplex::Session<'d>,));
    let decl = quote!(#(#lives,)* #(#params,)* #outputs);
    let preds = quote!(where #bounds #sources #bound);
    let [phase, origin] = spec.state_generics.idents(["__H2Row", "__Origin"]);
    let mut rows = Rows::default();
    let routes = entries
        .iter()
        .map(|item| request_cases(&mut rows, &origin, paths, spec, item))
        .collect();
    let duplex = session
        .map(|session| quote!(#core::manifold::duplex::input::State<'d,#session,#h2::conn::event::Buf<'d>>));
    let Rows {
        variants,
        charged,
        phases,
    } = rows;
    let arg = (!charged.is_empty()).then_some(&origin);
    let ty = quote!(#phase<#(#lives,)* #args #outputs #arg>);
    let input = Input {
        phase,
        routes,
        charged,
        duplex,
    };
    let def = incoming_definition(
        paths,
        context,
        &input,
        &ty,
        (&decl, &preds),
        variants,
        phases,
    );
    (input, ty, def)
}
