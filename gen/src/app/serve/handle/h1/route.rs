use proc_macro2::TokenStream;
use quote::quote;

use crate::{app::spec::Entry, runtime::paths::Paths, types::Generics};

pub(super) fn line_type(paths: &Paths, request: &TokenStream, entry: &Entry) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let http = &paths.http;
    if entry.upgrade || !entry.guards.is_empty() {
        quote!(#h1::wire::head::Source)
    } else if !entry.request.query {
        quote!(#http::h1::head::line::Parts)
    } else {
        quote!(
            <<#request as #core::route::Schema>::Query
                as #core::route::field::query::Fields<#request>>::Input<
                    #h1::wire::head::Source,
                    #http::h1::head::line::Parts
                >
        )
    }
}

pub(super) fn projection(paths: &Paths, request: &TokenStream, upgrade: bool) -> TokenStream {
    let core = &paths.core;
    if upgrade {
        quote!(#core::request::raw::Wire)
    } else {
        quote!(<#request as #core::route::Schema>::Head)
    }
}

pub(super) fn storage(
    paths: &Paths,
    request: &TokenStream,
    line: &TokenStream,
    projection: &TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    quote!(<#projection as #h1::wire::head::Storage<#request, #line>>)
}

pub(super) fn ty(
    paths: &Paths,
    name: &TokenStream,
    request: &TokenStream,
    storage: &TokenStream,
    admission: &TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let http = &paths.http;
    quote!(
        #name<
            #storage::Source,
            #storage::Token,
            <#request as #http::request::Fields>::RawHeaders,
            #admission,
            <#request as #core::route::Schema>::RawParams,
            #http::field::head::Flags
        >
    )
}

// The fragments below are inserted into the one generated request arm.
// Error/More/End fragments are code-generation tokens, not runtime callables.
pub(super) fn fresh(
    paths: &Paths,
    names: &Generics,
    request: &TokenStream,
    storage: &TokenStream,
    admission_ty: &TokenStream,
    negotiate: &TokenStream,
    more: TokenStream,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let head_error = quote!(#http::h1::head::Error::<
        <#request as #http::request::Fields>::Error,
        <#admission_ty as #http::h1::head::Admission>::Error
    >);
    let [
        input,
        line,
        raw,
        admission,
        canonical,
        flags,
        cursor,
        source,
        token,
        end,
        error,
    ] = names.locals([
        "input",
        "line",
        "raw",
        "admission",
        "canonical",
        "flags",
        "cursor",
        "source",
        "token",
        "end",
        "error",
    ]);
    let [capacity, method] = names.locals(["capacity", "method"]);
    quote! {
        let mut #raw = <#request as #http::request::Fields>::RawHeaders::default();
        let mut #admission = <#admission_ty as ::core::default::Default>::default();
        let mut #canonical = #http::h1::head::request::Fields::default();
        let mut #flags = #http::field::head::Flags::default();
        let mut #cursor = match #http::h1::field::Cursor::after(&#line, 128) {
            ::core::result::Result::Ok(cursor) => cursor,
            ::core::result::Result::Err(cause) => {
                let #error = #head_error::Syntax(cause);
                #failed
            }
        };
        let #method = #h1::wire::head::method(&#line);
        match #http::h1::field::read::<#request, #admission_ty, { #negotiate }>(
            &mut #raw, &mut #admission, &mut #canonical, &mut #flags,
            &mut #cursor, #input.as_slice(), #line.version(),
        ) {
            ::core::result::Result::Err(#error) => { #failed }
            ::core::result::Result::Ok(::core::option::Option::None) => {
                let #capacity = match ::core::num::NonZero::new(#input.as_slice().len()) {
                    ::core::option::Option::Some(capacity) => capacity,
                    ::core::option::Option::None => ::core::num::NonZero::<usize>::MIN,
                };
                let #source = match #storage::capture(#line, #capacity).map_err(#head_error::from) {
                    ::core::result::Result::Ok(source) => source,
                    ::core::result::Result::Err(#error) => {
                        ::core::mem::drop(#admission);
                        #failed
                    }
                };
                let mut #token = <#storage::Token as ::core::default::Default>::default();
                if let ::core::result::Result::Err(#error) =
                    #storage::pending::<<#admission_ty as #http::h1::head::Admission>::Error>(
                        &mut #token, #input.as_slice(), 0, #cursor.field_start(),
                    )
                {
                    ::core::mem::drop(#source);
                    ::core::mem::drop(#token);
                    ::core::mem::drop(#admission);
                    #failed
                }
                #more
            }
            ::core::result::Result::Ok(::core::option::Option::Some(#end)) => {
                #complete
            }
        }
    }
}

pub(super) fn initialize(names: &Generics, header: &TokenStream) -> TokenStream {
    let [
        source,
        token,
        raw,
        admission,
        canonical,
        flags,
        cursor,
        params,
        method,
    ] = names.locals([
        "source",
        "token",
        "raw",
        "admission",
        "canonical",
        "flags",
        "cursor",
        "params",
        "method",
    ]);
    quote!(#header {
        source: #source, token: #token, raw: #raw, admission: #admission,
        canonical: #canonical, flags: #flags, cursor: #cursor,
        params: #params, method: #method,
    })
}

pub(super) fn after_line(
    paths: &Paths,
    names: &Generics,
    header_type: &TokenStream,
    request_type: &TokenStream,
    storage: &TokenStream,
    admission_ty: &TokenStream,
    failed: TokenStream,
    ready: TokenStream,
) -> TokenStream {
    let http = &paths.http;
    let h1 = &paths.h1;
    let head_error = quote!(#http::h1::head::Error::<
        <#request_type as #http::request::Fields>::Error,
        <#admission_ty as #http::h1::head::Admission>::Error
    >);
    let [
        source,
        params,
        header,
        line,
        length,
        method,
        cursor,
        error,
        cause,
    ] = names.locals([
        "source",
        "params",
        "header",
        "line",
        "head_length",
        "method",
        "cursor",
        "error",
        "cause",
    ]);
    let ty = ty(paths, header_type, request_type, storage, admission_ty);
    quote! {
        let #length = #source.as_ref().len();
        if #length > <#admission_ty as #http::h1::head::Admission>::MAX_BYTES
            .min(#http::h1::head::MAX_BYTES)
        {
            drop(#source);
            let #error = #head_error::Length { len: #length };
            #failed
        }
        let #method = #h1::wire::head::method(&#line);
        let #cursor = match #http::h1::field::Cursor::after(&#line, 128) {
            Ok(cursor) => cursor,
            Err(#cause) => {
                drop(#source);
                let #error = #head_error::Syntax(#cause);
                #failed
            }
        };
        let mut #header: #ty = #header_type {
            source: <#storage::Source as ::core::convert::From<#h1::wire::head::Source>>::from(#source),
            token: ::core::default::Default::default(),
            raw: ::core::default::Default::default(),
            admission: ::core::default::Default::default(),
            canonical: ::core::default::Default::default(),
            flags: ::core::default::Default::default(),
            cursor: #cursor,
            params: #params,
            method: #method,
        };
        #ready
    }
}

pub(super) fn resume(
    names: &Generics,
    receiver: TokenStream,
    storage: &TokenStream,
    admission_ty: &TokenStream,
    negotiate: &TokenStream,
    more: TokenStream,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let [input, header, base, end, error] =
        names.locals(["input", "header", "base", "end", "error"]);
    quote! {
        let #base = #header.cursor.next();
        match #storage::resume::<#admission_ty, { #negotiate }>(
            #receiver, #input.as_slice(), #base,
        ) {
            Err(#error) => { #failed }
            Ok(None) => { #more }
            Ok(Some(#end)) => {
                #input.consume_max(#end.wire_len().get() as usize - #base);
                #complete
            }
        }
    }
}

pub(super) fn take_fields(names: &Generics, header_ty: &TokenStream) -> TokenStream {
    let [
        header,
        source,
        token,
        raw,
        admission,
        canonical,
        params,
        method,
    ] = names.locals([
        "header",
        "source",
        "token",
        "raw",
        "admission",
        "canonical",
        "params",
        "method",
    ]);
    quote! {
        let #header_ty {
            source: #source, token: #token, raw: mut #raw,
            admission: #admission, canonical: #canonical,
            flags: _, cursor: _, params: #params, method: #method,
        } = #header;
        ::core::mem::drop(#token);
    }
}

pub(super) fn finish(
    paths: &Paths,
    names: &Generics,
    request: &TokenStream,
    admission_ty: &TokenStream,
    metadata: TokenStream,
    admission_input: TokenStream,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let head_error = quote!(#http::h1::head::Error::<
        <#request as #http::request::Fields>::Error,
        <#admission_ty as #http::h1::head::Admission>::Error
    >);
    let [
        parts,
        canonical,
        method,
        admission,
        admitted,
        layout,
        head_connection,
        response,
        body,
        expectation,
        end,
        error,
        head_framing,
        head_len,
    ] = names.locals([
        "parts",
        "canonical",
        "method",
        "admission",
        "admitted",
        "layout",
        "head_connection",
        "response",
        "body",
        "expectation",
        "end",
        "error",
        "head_framing",
        "head_len",
    ]);
    quote! {
        let #parts = #metadata;
        let (#head_framing, #layout) = match #h1::wire::head::admit::<
            <#request as #http::request::Fields>::Error,
            <#admission_ty as #http::h1::head::Admission>::Error,
        >(#parts, &#canonical, #method) {
            Ok(value) => value,
            Err(#error) => { #failed }
        };
        let #head_connection = if #canonical.routing.connection().is_persistent(#parts.version()) {
            #h1::wire::head::Connection::KeepAlive
        } else {
            #h1::wire::head::Connection::Close
        };
        let #body = #head_framing.body();
        let #expectation = #head_framing.expectation();
        let #admitted = match <#admission_ty as #http::h1::head::Admission>::finish(
            #admission, #admission_input, &#canonical, #body
        ).map_err(#head_error::Admission) {
            ::core::result::Result::Ok(value) => value,
            ::core::result::Result::Err(#error) => { #failed }
        };
        let #response = #h1::wire::response::Context::new(#method, #parts.version())
            .with_connection(#head_connection)
            .with_coding(#canonical.message.coding());
        let #head_len = #end.wire_len();
        #complete
    }
}

pub(super) fn query(
    paths: &Paths,
    names: &Generics,
    request: &TokenStream,
    line: &TokenStream,
    fresh: bool,
    line_required: bool,
) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let [raw, source, parsed_line] = names.locals(["raw", "source", "line"]);
    let query = quote!(<#request as #core::route::Schema>::Query);
    if fresh {
        quote!(
            <#query as #core::route::field::query::Fields<#request>>::parse_line(
                &mut #raw, &#parsed_line
            )
        )
    } else if line_required {
        quote!(
            <#query as #core::route::field::query::Fields<#request>>::parse_line(
                &mut #raw,
                &::core::borrow::Borrow::<#h1::wire::head::Source>::borrow(&#source).request(),
            )
        )
    } else {
        quote!(
            <#query as #core::route::field::query::Fields<#request>>::parse_input::<{
                #h1::wire::recv::BODY_CAPACITY
            }>(&mut #raw, ::core::borrow::Borrow::<#line>::borrow(&#source))
        )
    }
}

pub(super) fn line_owner(paths: &Paths) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    quote!(#core::o3::buffer::bytes::window::Snapshot<{ #h1::wire::recv::BODY_CAPACITY }>)
}

pub(super) fn line_start(
    paths: &Paths,
    names: &Generics,
    failed: TokenStream,
    more: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let [input, source, error] = names.locals(["input", "source", "error"]);
    quote! {
        let #source = match #h1::wire::head::start(#input.as_slice()) {
            Ok(source) => source,
            Err(#error) => { #failed }
        };
        #more
    }
}

fn line_fragment(
    paths: &Paths,
    names: &Generics,
    prior: TokenStream,
    failed: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let [input, fragment, error] = names.locals(["input", "fragment", "error"]);
    quote! {
        let #fragment = match #h1::wire::head::fragment(#prior, #input.as_slice()) {
            Ok(fragment) => fragment,
            Err(#error) => { #failed }
        };
    }
}

fn line_extend(
    paths: &Paths,
    names: &Generics,
    receiver: TokenStream,
    failed: TokenStream,
    more: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let [fragment, error] = names.locals(["fragment", "error"]);
    quote! {
        match #h1::wire::head::extend(#receiver, #fragment) {
            Err(#error) => { #failed }
            Ok(true) => { #complete }
            Ok(false) => { #more }
        }
    }
}

pub(super) fn line_resume(
    paths: &Paths,
    names: &Generics,
    failed: TokenStream,
    more: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let source = names.local("source");
    let fragment = line_fragment(paths, names, quote!(#source.as_ref()), failed.clone());
    let extend = line_extend(paths, names, quote!(#source), failed, more, complete);
    quote! {
        #fragment
        #extend
    }
}

pub(super) fn line_prefixed(
    paths: &Paths,
    names: &Generics,
    failed: TokenStream,
    more: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let [prefix, prefix_bytes, source, capacity, fragment, error] = names.locals([
        "prefix",
        "prefix_bytes",
        "source",
        "capacity",
        "fragment",
        "error",
    ]);
    let owner = line_owner(paths);
    let fragment_code = line_fragment(paths, names, quote!(#prefix_bytes), failed.clone());
    let owned_failed = quote! {
        ::core::mem::drop(#source);
        #failed
    };
    let extend = line_extend(
        paths,
        names,
        quote!(&mut #source),
        owned_failed,
        more,
        complete,
    );
    quote! {
        let #prefix_bytes = #prefix.as_ref();
        if #http::h1::head::line::Request::try_partial(#prefix_bytes).is_err() {
            let #error = #h1::wire::parsing::Rejection::Close(
                #http::h1::codec::canned::BAD_REQUEST
            );
            #failed
        }
        #fragment_code
        let #capacity = match ::core::num::NonZero::new(
            #prefix_bytes.len() + #fragment.len()
        ) {
            ::core::option::Option::Some(capacity) => capacity,
            ::core::option::Option::None => ::core::num::NonZero::<usize>::MIN,
        };
        let mut #source = match <#owner>::try_copy(#prefix_bytes, #capacity) {
            ::core::result::Result::Ok(source) => source,
            ::core::result::Result::Err(cause) => {
                let #error = #h1::wire::parsing::Rejection::Failed(
                    #h1::wire::Failure::Input(#h1::wire::InputError::Storage(cause))
                );
                #failed
            }
        };
        #extend
    }
}

pub(super) fn cold_type(paths: &Paths, name: &TokenStream) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let http = &paths.http;
    quote!(#name<
        #http::h1::head::line::Parts,
        <#core::request::raw::Values<()> as #h1::wire::head::Storage<
            (), #http::h1::head::line::Parts
        >>::Token,
        (), (), (), ()
    >)
}

pub(super) fn cold_start(
    paths: &Paths,
    names: &Generics,
    name: &TokenStream,
    line_value: TokenStream,
    release_line: TokenStream,
    failed: TokenStream,
    ready: TokenStream,
) -> TokenStream {
    let [header, error] = names.locals(["header", "error"]);
    let ty = cold_type(paths, name);
    quote! {
        let mut #header: #ty = match #name::try_cold(&#line_value) {
            Ok(header) => header,
            Err(#error) => { #release_line #failed }
        };
        #release_line
        #ready
    }
}

pub(super) fn cold_fields(
    names: &Generics,
    fresh: bool,
    more: TokenStream,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let [input, header, end, error] = names.locals(["input", "header", "end", "error"]);
    let base = if fresh {
        quote!(0usize)
    } else {
        quote!(#header.cursor.next())
    };
    quote! {
        match #header.read(#input.as_slice(), #base) {
            Err(#error) => { #failed }
            Ok(None) => { #more }
            Ok(Some(#end)) => { #complete }
        }
    }
}

pub(super) fn cold_finish(
    paths: &Paths,
    names: &Generics,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let [source, canonical, method, error] =
        names.locals(["source", "canonical", "method", "error"]);
    quote! {
        if let Err(#error) = #h1::wire::head::finish_cold(&#source, &#canonical, #method) {
            #failed
        }
        #complete
    }
}

pub(super) fn cold_rejection(paths: &Paths, names: &Generics) -> TokenStream {
    let h1 = &paths.h1;
    let error = names.local("error");
    quote!(#h1::wire::parsing::Rejection::cold(#error))
}

pub(super) fn pause(paths: &Paths, names: &Generics) -> TokenStream {
    let h1 = &paths.h1;
    let [input, native, checkpoint, head_progress] =
        names.locals(["input", "native", "checkpoint", "head_progress"]);
    quote! {
        #input.consume_max(::core::primitive::usize::MAX);
        #native.get_mut().truncate(#checkpoint);
        *#head_progress = #h1::server::deadline::Head::Pending;
        return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
    }
}

pub(super) fn line_arm(
    paths: &Paths,
    names: &Generics,
    state: &super::plan::State,
    failed: TokenStream,
) -> TokenStream {
    let [input, rest, source, fragment] = names.locals(["input", "rest", "source", "fragment"]);
    let state_name = &state.name;
    let project = state.value(paths, names, &line_owner(paths), &source);
    let release = super::plan::State::drop(names, &source);
    let take = super::plan::State::take(names, &source);
    let more = pause(paths, names);
    let read = line_resume(
        paths,
        names,
        quote! { #release #failed },
        more,
        quote! { #take (#source, #fragment.len()) },
    );
    quote! {
        #state_name::Line { .. } => {
            let #input = &mut *#rest;
            #project
            #read
        },
    }
}

pub(super) fn prefix_arm(
    paths: &Paths,
    names: &Generics,
    state: &super::plan::State,
    failed: TokenStream,
) -> TokenStream {
    let [input, rest, request, prefix, source, fragment] =
        names.locals(["input", "rest", "request", "prefix", "source", "fragment"]);
    let state_name = &state.name;
    let failed = quote! {
        *#request = #state_name::Empty;
        #failed
    };
    let pause = pause(paths, names);
    let read = line_prefixed(
        paths,
        names,
        failed,
        quote! {
            *#request = #state_name::Line { source: #source };
            #pause
        },
        quote! {
            *#request = #state_name::Empty;
            (#source, #fragment.len())
        },
    );
    quote! {
        #state_name::Prefix { prefix: #prefix } => {
            let #input = &mut *#rest;
            #read
        },
    }
}

pub(super) fn stored_head(
    paths: &Paths,
    names: &Generics,
    state: &super::plan::State,
    request: &TokenStream,
    storage: &TokenStream,
    admission: &TokenStream,
    negotiate: &TokenStream,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let header = names.local("header");
    let header_type = ty(paths, &state.header, request, storage, admission);
    let project = state.value(paths, names, &header_type, &header);
    let release = super::plan::State::drop(names, &header);
    let take = super::plan::State::take(names, &header);
    let fields = take_fields(names, &state.header);
    let input = names.local("input");
    let read = resume(
        names,
        quote!(#header),
        storage,
        admission,
        negotiate,
        pause(paths, names),
        quote! { #release #failed },
        quote! {
            #take
            #fields
            let #input = *#input;
            #complete
        },
    );
    quote! { #project #read }
}

pub(super) fn head_arm(
    paths: &Paths,
    names: &Generics,
    state: &super::plan::State,
    index: usize,
    request: &TokenStream,
    storage: &TokenStream,
    admission: &TokenStream,
    negotiate: &TokenStream,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let [input, rest] = names.locals(["input", "rest"]);
    let state_name = &state.name;
    let variant = super::plan::State::head(index);
    let read = stored_head(
        paths, names, state, request, storage, admission, negotiate, failed, complete,
    );
    quote! {
        #state_name::#variant { .. } => {
            let #input = &mut *#rest;
            #read
        },
    }
}

pub(super) fn enter_head(
    paths: &Paths,
    names: &Generics,
    state: &super::plan::State,
    index: usize,
    storage: &TokenStream,
    admission: &TokenStream,
    negotiate: &TokenStream,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let [request, header, input] = names.locals(["request", "header", "input"]);
    let state_name = &state.name;
    let variant = super::plan::State::head(index);
    let fields = take_fields(names, &state.header);
    let pause = pause(paths, names);
    resume(
        names,
        quote!(&mut #header),
        storage,
        admission,
        negotiate,
        quote! {
            *#request = #state_name::#variant { header: #header };
            #pause
        },
        quote! { drop(#header); #failed },
        quote! {
            #fields
            let #input = *#input;
            #complete
        },
    )
}

pub(super) fn cold_arm(
    paths: &Paths,
    names: &Generics,
    state: &super::plan::State,
    failed: TokenStream,
    complete: TokenStream,
) -> TokenStream {
    let [input, rest, header] = names.locals(["input", "rest", "header"]);
    let state_name = &state.name;
    let project = state.value(paths, names, &cold_type(paths, &state.header), &header);
    let release = super::plan::State::drop(names, &header);
    let take = super::plan::State::take(names, &header);
    let fields = take_fields(names, &state.header);
    let read = cold_fields(
        names,
        false,
        pause(paths, names),
        quote! { #release #failed },
        quote! { #take #fields #complete },
    );
    quote! {
        #state_name::Unrouted { .. } => {
            let #input = &mut *#rest;
            #project
            #read
        },
    }
}

pub(super) fn rejection(paths: &Paths, names: &Generics, upgrade: bool) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let [error, cause] = names.locals(["error", "cause"]);
    let admission = if upgrade {
        quote!(#h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Upgrade(#cause)))
    } else {
        quote!(match #cause {})
    };
    quote!(match #error {
        #http::h1::head::Error::Storage(#cause) =>
            #h1::wire::parsing::Rejection::Failed(
                #h1::wire::Failure::Input(#h1::wire::InputError::Storage(#cause)),
            ),
        #http::h1::head::Error::Admission(#cause) => #admission,
        #http::h1::head::Error::UnsupportedTransferEncoding =>
            #h1::wire::parsing::Rejection::Close(
                #http::h1::codec::canned::NOT_IMPLEMENTED,
            ),
        _ => #h1::wire::parsing::Rejection::Close(
            #http::h1::codec::canned::BAD_REQUEST,
        ),
    })
}
