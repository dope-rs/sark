use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        serve::{Mode, ProtocolPlan, RouteSpec},
        spec::Spec,
    },
    runtime::paths::Paths,
    types::Generics,
};

pub(super) enum Http {
    One,
    Two,
    Three,
}

pub(super) struct Bounds {
    pub(super) routes: TokenStream,
    pub(super) makers: TokenStream,
    pub(super) sources: TokenStream,
}

impl Http {
    pub(super) fn bounds(self, paths: &Paths, plan: &ProtocolPlan<'_>) -> Bounds {
        let core = &paths.core;
        let fiber = &paths.fiber;
        let state = plan.spec.state.ty();
        let [env, value, frame, window] = plan.spec.state_generics.lives([
            "env",
            "__input_value",
            "__input_frame",
            "__input_ranges",
        ]);
        let unit = quote!(());
        let never = quote!(::core::convert::Infallible);
        let (input, ranges) = match self {
            Self::One => (&unit, &unit),
            Self::Two => (&never, &never),
            Self::Three => (&unit, &never),
        };
        let fresh = matches!(self, Self::One);
        let mut routes = TokenStream::new();
        let mut makers = TokenStream::new();
        let mut sources = TokenStream::new();
        for item in &plan.entries {
            let request = &item.schema;
            let route = &item.entry.route;
            if let Mode::Fiber { fiber: task, .. } = &item.mode {
                let future = &task.future;
                let maker = &task.maker;
                let owned = quote!(#core::route::Own<'d, #input, #ranges>);
                let output = if let Some(inline) = &item.entry.inline {
                    let output = &inline.output;
                    let bound = &inline.bound;
                    let input = quote!(#request: #owned,);
                    if !fresh {
                        sources.extend([input.clone()]);
                    }
                    makers.extend(quote! {
                        #input
                        #output: #core::http::payload::response::dispatch::Emit<'d, 'd, #route, #ranges,
                            Kind = #core::http::payload::response::dispatch::Sync,
                            Stream = #core::http::payload::response::dispatch::Never, Bound = #bound>,
                    });
                    quote!(#output)
                } else {
                    let actual =
                        quote!(#fiber::manifold::runtime::TaskRoute<'d, #state, #input, #ranges>);
                    let bound = quote!(#route: #actual,);
                    if !fresh {
                        sources.extend([bound.clone()]);
                    }
                    routes.extend([bound]);
                    quote!(<#route as #actual>::Output)
                };
                makers.extend(quote! {
                    #future: #fiber::dope_fiber::task::Fiber<'d, Output = #output>,
                    #maker: ::core::marker::Copy + #env + ::core::ops::FnOnce((
                        <#request as #owned>::Ready, &#env #state,
                        #fiber::dope::core::driver::schedule::clock::timer::Timer<'d>,
                    )) -> #future,
                });
                continue;
            }
            let upgrade = item.entry.mode.is_upgrade();
            if upgrade && !fresh {
                continue;
            }
            let duplex = matches!(item.mode, Mode::Duplex { .. });
            let buffer =
                quote!(<<#request as #core::route::Schema>::Body as #core::body::flow::Buffer<'d>>);
            let mut require = |lives: TokenStream, storage: TokenStream| {
                let argument = quote!(&#value mut #buffer::#storage);
                routes.extend(
                    quote!(for<#lives> #request: #core::route::Project<'d, #argument, #ranges>,),
                );
                if !duplex {
                    routes.extend(quote!(for<#lives> #route: #core::manifold::Invoke<'d, #state, #argument, #ranges>,));
                }
            };
            if !duplex || (fresh && !upgrade) {
                require(quote!(#value), quote!(Output<#input, #ranges>));
            }
            if fresh || duplex {
                require(quote!(#value, #frame), quote!(Ready<#frame>));
            }
            if fresh && !upgrade {
                require(
                    quote!(#value, #frame, #window),
                    quote!(Ranged<#frame, #window, u32>),
                );
            }
        }
        Bounds {
            routes,
            makers,
            sources,
        }
    }
}

pub(super) struct Schema {
    pub(super) routes: TokenStream,
    pub(super) requests: TokenStream,
    pub(super) heads: TokenStream,
    pub(super) checks: TokenStream,
}

impl Schema {
    pub(super) fn requests<'a, 'spec: 'a, M: 'a>(
        scope: &Generics,
        entries: impl Iterator<Item = &'a RouteSpec<'spec, M>>,
    ) -> TokenStream {
        let clauses = &scope.predicates;
        let bounds = entries.map(|item| &item.bound);
        quote!(#(#clauses,)* #(#bounds)*)
    }

    pub(super) fn new<M>(paths: &Paths, spec: &Spec, entries: &[RouteSpec<'_, M>]) -> Self {
        let core = &paths.core;
        let [env, stream] = spec.state_generics.lives(["env", "stream"]);
        let mut routes = TokenStream::new();
        let mut heads = TokenStream::new();
        let mut checks = TokenStream::new();
        for (index, item) in entries.iter().enumerate() {
            let (invoke, head) =
                item.entry
                    .bounds(paths, spec, [&env, &stream], &item.schema, index);
            routes.extend(invoke);
            routes.extend(head.clone());
            heads.extend(head);
            let names = spec.route_plan.param_names(index);
            let count = names.len();
            if count == 0 && !item.entry.request.path {
                continue;
            }
            let request = &item.schema;
            let span = item.entry.paths.0.span();
            let mut errors = TokenStream::new();
            let mut expected = TokenStream::new();
            for (slot, name) in names.enumerate() {
                let error = format!("path schema requires `{name}` at slot {slot}");
                errors.extend(quote::quote_spanned!(span=> #slot => ::core::panic!(#error),));
                let name = syn::LitByteStr::new(name.as_bytes(), span);
                expected.extend(quote!(#name,));
            }
            let extra = format!("path schema has an extra parameter at slot {count}");
            checks.extend(quote::quote_spanned! {span=>
                const {
                    if let ::core::option::Option::Some(slot) = #core::route::PathCapture::mismatch(
                        &[#expected],
                        <#request as #core::route::Schema>::PATH_NAMES,
                    ) {
                        match slot { #errors _ => ::core::panic!(#extra) }
                    }
                };
            });
        }
        Self {
            routes,
            requests: Self::requests(&spec.state_generics, entries.iter()),
            heads,
            checks,
        }
    }
}
