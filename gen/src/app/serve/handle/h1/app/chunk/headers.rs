use crate::{
    app::{
        route::Method,
        serve::{
            Mode, RouteSpec,
            flat::{self, Flat},
            handle::{
                self, Context,
                h1::{plan::H1Plan, route},
                head,
            },
            task::Task,
        },
    },
    macros::tokens,
    runtime::paths::Paths,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

pub(super) fn guard_arguments(
    paths: &Paths,
    item: &RouteSpec<'_, Mode<'_>>,
) -> (TokenStream, TokenStream) {
    handle::guard_type(&item.entry.guards).map_or_else(
        || (quote!(()), quote!(())),
        |guard| {
            let method = item.entry.method.http_token(paths);
            (guard, quote!(&#method))
        },
    )
}

pub(super) fn body_call(
    paths: &Paths,
    item: &RouteSpec<'_, Mode<'_>>,
    method: TokenStream,
    fresh: &syn::Ident,
    generics: TokenStream,
    args: TokenStream,
    tags: TokenStream,
) -> TokenStream {
    let route = &item.entry.route;
    let limit = route::chunk_limit(paths, item);
    let call = |empty: bool, maximum: TokenStream| {
        quote! {
            unsafe { #method::<#fresh, #empty, #generics>(#args, #maximum, #limit, #tags, native) }
        }
    };
    let normal = call(item.is_bodyless(), quote!(<#route>::MAX_BODY));
    if !item.is_bodyless() {
        return normal;
    }
    let http = &paths.http;
    let chunks = call(false, quote!(0));
    quote! {
        if matches!(framing.body(), #http::h1::framing::RequestBody::Chunked) {
            #chunks
        } else {
            #normal
        }
    }
}

pub(super) fn response_storage(
    context: &Context<'_, '_, '_>,
    direct: &Flat,
    item: &RouteSpec<'_, Mode<'_>>,
    task: Option<Task<'_, '_>>,
) -> (bool, TokenStream, TokenStream, TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let [this, pool] = names.locals(["this", "tasks"]);
    let [f_gzip, f_tasks, f_quotas] = ["gzip", "tasks", "quotas"].map(tokens::local);
    match task {
        Some(task) if item.entry.method != Method::Head => {
            let case = flat::case(&direct.name, &task.phase("Task"));
            let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            (
                true,
                quote!((&mut #pool, #case)),
                quota,
                quote!(let mut #pool = #this.#f_tasks.as_mut().scope();),
                quote!(&mut ()),
            )
        }
        Some(_) => (
            true,
            quote!(()),
            quote!([]),
            TokenStream::new(),
            quote!(&mut ()),
        ),
        None => (
            false,
            quote!(()),
            quote!([]),
            TokenStream::new(),
            quote!(#this.#f_gzip),
        ),
    }
}

pub(super) fn head_entries(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    index: usize,
    item: &RouteSpec<'_, Mode<'_>>,
    request: &TokenStream,
    line_ty: &TokenStream,
) -> [TokenStream; 3] {
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let root = names.local("__request_state");
    let route = &item.entry.route;
    let tag = &plan.state.tag;
    let state = &plan.state.ty;
    let head_tag = format_ident!("{tag}Head{index:04}");
    let [line, input, turn, life, clock, id, native, params, app] = names.locals([
        "line",
        "input",
        "turn",
        "lifecycle",
        "clock",
        "id",
        "native",
        "params",
        "__head_application",
    ]);
    let f_state = tokens::local("state");
    let project = route::projection(paths, request, item.entry.mode.is_upgrade());
    let storage = route::storage(paths, request, line_ty, &project);
    let accept = if item.entry.mode.is_upgrade() {
        quote!(#h1::sark_ws::upgrade::request::Admission)
    } else {
        quote!(())
    };
    let header = route::ty(paths, &plan.state.header, request, &storage, &accept);
    let pending = quote!(#h1::session::raw::Value<#tag, #header>);
    let negot = if matches!(item.mode, Mode::Sync) {
        quote!({
            matches!(<#route as #h1::route::PolicyOf>::POLICY.mode,
                #h1::route::Mode::Gzip | #h1::route::Mode::RequiredGzip)
        })
    } else {
        quote!(false)
    };
    let common = quote!(#root, #turn, #life, #clock, #id, #app, #native);
    let env = names.lifetime("env");
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let head = quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    [
        quote!(#head::receive::<#negot>(
            self, #line, #params, #head_tag, #common)),
        quote!(#head::read_stored::<#negot>(
            self, #line, #input, #params, #head_tag, #common)),
        quote!(#head::resume::<#negot>(
            self, #input, 0 as #tag, #common)),
    ]
    .map(|call| {
        quote! {
            const {
                assert!(::core::mem::size_of::<#state>() >= ::core::mem::size_of::<#pending>());
                assert!(::core::mem::align_of::<#state>() >= ::core::mem::align_of::<#pending>());
            }
            let #app = *self.as_ref().project_ref().#f_state;
            return unsafe { #call };
        }
    })
}

pub(super) fn select_head(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    select: &head::Names,
    fresh: bool,
    arms: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let root = names.local("__request_state");
    let h1 = &paths.h1;
    let selector = &select.head_plan;
    let tag = &plan.state.tag;
    let state = &plan.state.ty;
    let cold_tag = format_ident!("{tag}Unrouted");
    let cold = route::cold_type(paths);
    let pending = quote!(#h1::session::raw::Value<#tag, #cold>);
    let [
        turn,
        life,
        id,
        native,
        input,
        line,
        view,
        method,
        target,
        selected,
    ] = names.locals([
        "turn",
        "lifecycle",
        "id",
        "native",
        "input",
        "line",
        "line_view",
        "method",
        "target",
        "selected",
    ]);
    let cold = if fresh {
        quote! {
            <Self as #h1::session::raw::Dispatch<'d, _, _, _>>::cold::<#tag>(
                #line, #root, #turn, #life, #id, #cold_tag, #native,
            )
        }
    } else {
        quote! {
            <Self as #h1::session::raw::Dispatch<'d, _, _, _>>::cold_stored::<#tag>(
                #line, #input, #root, #turn, #life, #id, #cold_tag, #native,
            )
        }
    };
    quote! {
        let #selected = {
            let #view = #line.request();
            if let Some(#method) = #view.matched()
                && let Some(#target) = #view.path()
            {
                <#selector>::select(#method, #target, None)
            } else {
                None
            }
        };
        if let Some(#selected) = #selected {
            match #selected { #arms }
        }
        const {
            assert!(::core::mem::size_of::<#state>() >= ::core::mem::size_of::<#pending>());
            assert!(::core::mem::align_of::<#state>() >= ::core::mem::align_of::<#pending>());
        }
        unsafe { #cold }
    }
}
