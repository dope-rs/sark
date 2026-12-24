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
    seek(tokens, name).is_some()
}

/// where this word stands first
fn seek(tokens: proc_macro2::TokenStream, name: &str) -> Option<proc_macro2::Ident> {
    use proc_macro2::TokenTree;
    tokens.into_iter().find_map(|token| match token {
        TokenTree::Ident(id) => (id == name).then_some(id),
        TokenTree::Group(group) => seek(group.stream(), name),
        TokenTree::Literal(_) | TokenTree::Punct(_) => None,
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

/// A server out of a struct: every worker opens one of it, and `run` ends with the process
///
/// ```no_run
/// #[derive(sark::Server)]
/// #[server(h1 = "127.0.0.1:8080")]
/// struct Hello;
///
/// #[sark::routes]
/// impl Hello {
///     #[get("/:name")]
///     fn hello(name: String) -> String {
///         format!("Hello {name}")
///     }
/// }
///
/// fn main() -> Result<(), sark_fiber::run::Error> {
///     Hello::run()
/// }
/// ```
///
/// ```no_run
/// use sark_fiber::run;
/// use std::{net, num};
///
/// struct Inputs {
///     door: net::SocketAddr,
///     workers: Option<num::NonZeroUsize>,
/// }
///
/// #[derive(sark::Server)]
/// #[server(
///     // what `run` takes, and what all other values are read from; left out: `run` takes nothing
///     inputs = Inputs,
///     // a door without TLS, for HTTP/1.1
///     h1 = inputs.door,
///     // the same for HTTP/2; an address in letters is judged when this is compiled
///     h2c = "localhost:8082",
///     // for HTTP/1.1, under a path
///     unix = "/run/town.sock",
///     // how many threads, each on a processor of its own; left out: one for each processor
///     workers = inputs.workers,
///     // how many connections one worker holds, at most 131,072; left out: 32,768
///     peers = 100_000,
///     // who hears that the doors are open: a text for stdout, or the path of a file to make; left out: nobody
///     ready = "town",
/// )]
/// struct Town;
///
/// #[sark::routes]
/// impl Town {
///     #[get("/")]
///     const HOME: &str = "a town";
/// }
///
/// // prints `town listening on 127.0.0.1:8080`
/// fn main() -> Result<(), run::Error> {
///     let door = ([127, 0, 0, 1], 8080).into();
///     Town::run(Inputs { door, workers: None })
/// }
/// ```
///
/// ```no_run
/// use sark_fiber::run;
/// use std::path;
///
/// struct Inputs {
///     cert: path::PathBuf,
///     key: path::PathBuf,
///     bank: sark_client::Config,
/// }
///
/// #[derive(sark::Server)]
/// #[server(
///     inputs = Inputs,
///     // a door with TLS, for HTTP/2 and HTTP/1.1
///     https = "0.0.0.0:443",
///     // for HTTP/3
///     h3 = "0.0.0.0:443",
///     // for HTTP/2 alone
///     h2 = "0.0.0.0:8443",
///     // who makes the TLS of all these doors: rustls, out of the crate `dope-tls`
///     tls = dope_tls::Rustls,
///     // the certificate and its key, as PEM files
///     cert = inputs.cert,
///     key = inputs.key,
/// )]
/// struct Town {
///     // the same for a pool: `https://` wants it here, `sark_client::Client` alone goes in the clear
///     #[resource(from = inputs.bank)]
///     bank: sark_fiber::Over<sark_client::Client, dope_tls::Rustls>,
/// }
///
/// #[sark::routes]
/// impl Town {
///     #[get("/")]
///     const HOME: &str = "a town";
/// }
///
/// fn main() -> Result<(), run::Error> {
///     let [cert, key] = ["town.crt", "town.key"].map(Into::into);
///     let bank = "https://bank.example".parse().expect("a bank");
///     Town::run(Inputs { cert, key, bank })
/// }
/// ```
///
/// ```no_run
/// use sark_fiber::{log, run};
/// use std::fmt;
///
/// /// gzip at its sixth level, all else as in `Public`
/// enum Small {}
///
/// impl run::Policy for Small {
///     type Base = run::Public;
///
///     const LEVEL: i32 = 6;
/// }
///
/// /// only what went wrong
/// struct Faults;
///
/// impl log::Log for Faults {
///     fn error(text: fmt::Arguments<'_>) {
///         eprintln!("{text}");
///     }
///
///     fn warn(_: fmt::Arguments<'_>) {}
///
///     fn info(_: fmt::Arguments<'_>) {}
/// }
///
/// #[derive(sark::Server)]
/// #[server(
///     inputs = Vec<sark::Listener>,
///     // all doors in one list, in place of single ones
///     listen = inputs.clone(),
///     // how long a peer may be silent and a page may wait; left out: `run::Public`
///     policy = Small,
///     // who writes the lines of the log; left out: `log::Stderr`
///     log = Faults,
/// )]
/// struct Town;
///
/// #[sark::routes]
/// impl Town {
///     #[get("/")]
///     const HOME: &str = "a town";
/// }
///
/// // also `https://`, `h1-tls://`, `h2://` and `h3://`, which want `tls`, `cert` and `key`
/// fn main() -> Result<(), run::Error> {
///     let doors = ["http://0.0.0.0:80", "h2c://localhost:8082", "unix:/run/town.sock"];
///     Town::run(doors.map(|door| door.parse().expect("a door")).into())
/// }
/// ```
///
/// ```no_run
/// use sark_fiber::run;
/// use std::{net, path, time};
///
/// struct Inputs {
///     door: net::SocketAddr,
///     root: path::PathBuf,
/// }
///
/// #[derive(sark::Server)]
/// #[server(inputs = Inputs, h1 = inputs.door)]
/// #[http(
///     // the longest body in bytes, for pages without a `limit` of their own; left out: 1 MiB
///     body = 16 << 10,
///     // how often one address may ask one worker: eight workers let through up to eight times that; left out: no limit
///     // one count for the whole server belongs into Redis, see the example `limit`
///     worker_rate = run::Rate::new(60, time::Duration::from_mins(1)),
///     // the origin whose pages may read the answers, or `*`; left out: none
///     cors = "https://town.example",
///     // all answers say `cache-control: private, no-store`; left out: they do not
///     uncached = true,
///     // a line in the log for each request, and its number as `x-request-id`; left out: neither
///     access = true,
///     // no answer is compressed; left out: gzip or brotli, as the peer asks
///     coding = sark::Coding::Plain,
/// )]
/// struct Town {
///     // made by each worker out of the inputs and the resources
///     #[state(value = time::Instant::now())]
///     start: time::Instant,
///     // opened by each worker; `join`: how many questions a page may have out at once, left out: 1
///     #[resource(from = inputs.root, join = 2)]
///     maps: sark_fiber::Folder,
/// }
///
/// #[sark::routes]
/// impl Town {
///     #[get("/age")]
///     fn age(&self) -> u64 {
///         self.start.elapsed().as_secs()
///     }
///
///     #[get("/maps/*name")]
///     async fn map(&self, name: sark::files::Name) -> sark::Result<sark_fiber::File> {
///         self.maps.open(&name).await
///     }
/// }
///
/// fn main() -> Result<(), run::Error> {
///     let door = ([127, 0, 0, 1], 8080).into();
///     Town::run(Inputs { door, root: "maps".into() })
/// }
/// ```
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
