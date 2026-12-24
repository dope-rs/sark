mod cookie;
mod error;
mod form;
mod headers;
mod item;
mod json;
mod message;
mod paths;
mod routes;
mod server;
mod style;
mod text;

fn emit(result: syn::Result<proc_macro2::TokenStream>) -> proc_macro::TokenStream {
    result.unwrap_or_else(syn::Error::into_compile_error).into()
}

fn is_in(tokens: proc_macro2::TokenStream, name: &str) -> bool {
    use proc_macro2::TokenTree;
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(id) => id == name,
        TokenTree::Group(group) => is_in(group.stream(), name),
        TokenTree::Literal(_) | TokenTree::Punct(_) => false,
    })
}

/// The pages of a server: methods under `get` to `options`, `route`, `rpc`, `every`, `fallback` and `layer`.
#[proc_macro_attribute]
pub fn routes(
    attr: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    syn::parse_macro_input!(attr as syn::parse::Nothing);
    emit(routes::expand(syn::parse_macro_input!(input)))
}

/// Marks a method in `#[sark::routes]` as a layer applied with `#[layer(Self::method)]` on the impl or handler.
#[proc_macro_attribute]
pub fn layer(
    _: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    syn::Error::new_spanned(
        proc_macro2::TokenStream::from(input),
        "expected a layer method inside #[sark::routes]",
    )
    .into_compile_error()
    .into()
}

/// Reads query parameters with `#[query(default)]` on the struct and `name`, `default` or `clamp` on fields.
#[proc_macro_derive(Query, attributes(query))]
pub fn query(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(form::derive(syn::parse_macro_input!(input), false))
}

/// Reads a URL-encoded body with `#[form(default)]` on the struct and `name`, `default` or `clamp` on fields.
#[proc_macro_derive(Form, attributes(form))]
pub fn form(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(form::derive(syn::parse_macro_input!(input), true))
}

/// Reads the cookie named by `#[cookie("name")]` into a single-field tuple struct.
#[proc_macro_derive(Cookie, attributes(cookie))]
pub fn cookie(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(cookie::derive(syn::parse_macro_input!(input)))
}

/// Reads request headers and writes response headers with optional `#[header("name")]` field names.
#[proc_macro_derive(Headers, attributes(header))]
pub fn headers(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(headers::derive(syn::parse_macro_input!(input)))
}

/// Reads and writes singular `prost` fields by kind, tag, optional, required, enumeration, bytes and default.
#[proc_macro_derive(Front, attributes(prost))]
pub fn front(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(message::derive(syn::parse_macro_input!(input)))
}

/// Implements `From` for enum variants with `#[from]` on their only field.
#[proc_macro_derive(Error, attributes(from))]
pub fn derive(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(error::derive(syn::parse_macro_input!(input)))
}

/// Builds a fixed HTTP error from a status code and optional text.
#[proc_macro]
pub fn error(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use syn::parse::Parser;
    emit(error::parse.parse(input))
}

/// Builds a text response from a string literal with `{}` arguments and `{name}` captures.
#[proc_macro]
pub fn text(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use syn::parse::Parser;
    emit(text::parse.parse(input))
}

/// Builds a lowercase header name from a string literal.
#[proc_macro]
pub fn header(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(headers::header(syn::parse_macro_input!(input)))
}

/// A server out of a struct: `server(..)` names its doors, `http(..)` its limits, `resource` a field of each worker.
#[proc_macro_derive(Server, attributes(server, http, state, resource))]
pub fn server(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(server::derive(syn::parse_macro_input!(input)))
}

/// Reads `#[json]` with case, arms, tag, name, other, flatten, strict, validate, default, null, missing and bytes.
#[proc_macro_derive(Decode, attributes(json))]
pub fn decode(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(json::derive(syn::parse_macro_input!(input), true))
}

/// Writes JSON with `#[json(...)]` options `case`, `arms`, `tag`, `name`, `other`, `flatten` and `omit`.
#[proc_macro_derive(Encode, attributes(json))]
pub fn encode(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(json::derive(syn::parse_macro_input!(input), false))
}
