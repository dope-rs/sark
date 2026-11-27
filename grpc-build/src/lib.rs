use std::collections::{BTreeMap, BTreeSet};

use heck::ToSnakeCase;
use proc_macro2::{Ident, Span, TokenStream, TokenTree};
use quote::quote;

pub use prost_build;

pub fn config() -> prost_build::Config {
    let mut config = prost_build::Config::new();
    config.btree_map(["."]);
    config.skip_debug(["."]);
    config.type_attribute(".", "#[derive(Debug)]");
    config.service_generator(Box::<Generator>::default());
    config
}

#[derive(Default)]
pub struct Generator(BTreeMap<String, Vec<prost_build::Service>>);

impl prost_build::ServiceGenerator for Generator {
    fn generate(&mut self, service: prost_build::Service, buffer: &mut String) {
        self.0
            .entry(service.package.clone())
            .or_default()
            .push(service);
        buffer.push('\n');
    }

    fn finalize_package(&mut self, package: &str, buffer: &mut String) {
        let Some(services) = self.0.remove(package) else {
            return;
        };
        let result = emit(&services, buffer);
        buffer.push_str(
            &match result {
                Ok(tokens) => tokens,
                Err(error) => error.to_compile_error(),
            }
            .to_string(),
        );
    }
}

fn names(tokens: TokenStream, reserved: &mut BTreeSet<String>) {
    for token in tokens {
        match token {
            TokenTree::Ident(name) => {
                reserved.insert(name.to_string().trim_start_matches("r#").to_owned());
            }
            TokenTree::Group(group) => names(group.stream(), reserved),
            _ => {}
        }
    }
}

fn unique(mut name: String, reserved: &mut BTreeSet<String>) -> syn::Result<Ident> {
    if name.starts_with(|ch: char| ch.is_ascii_digit()) {
        name.insert(0, '_');
    }
    while !reserved.insert(name.clone()) {
        name.push('_');
    }
    syn::parse_str(&name)
}

fn emit(services: &[prost_build::Service], source: &str) -> syn::Result<TokenStream> {
    let mut reserved = BTreeSet::new();
    names(syn::parse_str(source)?, &mut reserved);
    for service in services {
        for method in &service.methods {
            names(syn::parse_str(&method.input_type)?, &mut reserved);
            names(syn::parse_str(&method.output_type)?, &mut reserved);
        }
    }
    let mut result = TokenStream::new();
    for service in services {
        let module = unique(
            format!("{}_server", service.name.to_snake_case()),
            &mut reserved,
        )?;
        let mut aliases = TokenStream::new();
        let mut methods = Vec::with_capacity(service.methods.len());
        let mut paths = BTreeSet::new();
        let mut method_names = BTreeSet::new();
        for (index, method) in service.methods.iter().enumerate() {
            let input = unique(
                format!("__{}Input{index}", service.name.trim_start_matches("r#")),
                &mut reserved,
            )?;
            let output = unique(
                format!("__{}Output{index}", service.name.trim_start_matches("r#")),
                &mut reserved,
            )?;
            let input_type: syn::Type = syn::parse_str(&method.input_type)?;
            let output_type: syn::Type = syn::parse_str(&method.output_type)?;
            aliases.extend(quote! {
                type #input = #input_type;
                type #output = #output_type;
            });
            let path = format!(
                "/{}{}/{}",
                if service.package.is_empty() {
                    String::new()
                } else {
                    format!("{}.", service.package)
                },
                service.proto_name,
                method.proto_name
            );
            if !paths.insert(path.clone()) {
                return Err(syn::Error::new(
                    Span::call_site(),
                    "duplicate gRPC method path",
                ));
            }
            methods.push(Method {
                name: unique(method.name.clone(), &mut method_names)?,
                variant: syn::parse_str(&format!("Method{index}"))?,
                stream: syn::parse_str(&format!("Stream{index}"))?,
                input: syn::parse_quote!(super::#input),
                output: syn::parse_quote!(super::#output),
                path: syn::LitByteStr::new(path.as_bytes(), Span::call_site()),
                client: method.client_streaming,
                server: method.server_streaming,
            });
        }
        let modes = methods.iter().any(|m| !(m.client && m.server)).then(|| {
            quote!(
                use handler::modes;
            )
        });
        let output = methods.iter().any(|m| m.server).then(|| {
            quote!(
                use handler::output;
            )
        });
        let codec = methods.iter().any(|m| m.client && m.server).then(|| {
            quote!(
                use grpc::Codec as _;
            )
        });
        let body = service_source(&methods);
        result.extend(quote! {
            #aliases
            pub mod #module {
                use ::sark_grpc as grpc;
                use grpc::server::runtime::{self, run};
                use grpc::server::service::{self, handler, timers};
                use run::app;
                #modes #output #codec
                #body
            }
        });
    }
    Ok(result)
}

struct Method {
    name: Ident,
    variant: Ident,
    stream: Ident,
    input: syn::Type,
    output: syn::Type,
    path: syn::LitByteStr,
    client: bool,
    server: bool,
}

impl Method {
    fn codec(&self) -> TokenStream {
        let (input, output) = (&self.input, &self.output);
        quote!(grpc::encode::Prost::<#output, #input>::new())
    }

    fn declaration(&self) -> TokenStream {
        let (name, input, output, stream) = (&self.name, &self.input, &self.output, &self.stream);
        let request = if self.client && self.server {
            quote!(output::BidiRequest<'_>)
        } else if self.client {
            quote!(modes::Request<modes::Messages<'_, '_, 'd, grpc::encode::Prost<#output, #input>>>)
        } else {
            quote!(modes::Request<#input>)
        };
        let generic = if self.client && !self.server {
            quote!(<'d>)
        } else {
            TokenStream::new()
        };
        if !self.server {
            return quote! {
                fn #name #generic(
                    &mut self, request: #request, reply: &mut service::Response<'_>,
                ) -> Result<#output, grpc::Status>;
            };
        }
        let bound = if self.client {
            quote!(output::Bidi<grpc::encode::Prost<#output, #input>, Response = #output, Timer = timers::Off>)
        } else {
            quote!(output::Stream<Response = #output, Timer = timers::Off>)
        };
        quote! {
            type #stream: #bound;
            fn #name(&mut self, request: #request) -> output::Response<Self::#stream>;
        }
    }

    fn request(&self) -> Option<TokenStream> {
        if self.client && self.server {
            return None;
        }
        let (name, variant) = (&self.name, &self.variant);
        let codec = self.codec();
        let input = if self.client {
            quote! {
                let service::Request { stream_id, head, messages, trailers } = _request;
                let request = modes::Request {
                    stream_id, head, trailers,
                    body: modes::Messages::new(messages, &mut codec),
                };
            }
        } else {
            quote! {
                let request = match handler::unary::decode(&mut codec, _request) {
                    Ok(request) => request,
                    Err(status) => {
                        _response.finish_with(status);
                        return handler::Production::Idle;
                    }
                };
            }
        };
        if self.server {
            Some(quote! {
                Call::#variant(slot) => {
                    let mut codec = #codec;
                    #input
                    let output = self.0.#name(request);
                    *_response.metadata_mut() = output.metadata;
                    *slot = Some(output::Producer::new(output.messages, output.trailers, output.status));
                    handler::Production::Ready
                }
            })
        } else {
            Some(quote! {
                Call::#variant => {
                    let mut codec = #codec;
                    #input
                    match self.0.#name(request, _response) {
                        Ok(message) => _response.push_encoded(&mut codec, &message),
                        Err(status) => _response.finish_empty(status),
                    }
                    handler::Production::Idle
                }
            })
        }
    }
}

fn service_source(methods: &[Method]) -> TokenStream {
    let declarations = methods.iter().map(Method::declaration);
    let buffered = methods
        .iter()
        .any(|method| !(method.client && method.server));
    let streaming = methods.iter().any(|method| method.server);
    let generic = streaming.then(|| quote!(<S: Service>));
    let args = streaming.then(|| quote!(<S>));
    let variants = methods.iter().map(|method| {
        let (variant, stream) = (&method.variant, &method.stream);
        match (method.client, method.server) {
            (_, false) => quote!(#variant),
            (false, true) => quote!(#variant(Option<output::Producer<S::#stream>>)),
            (true, true) => quote!(#variant(output::Producer<S::#stream>)),
        }
    });
    let start = methods.iter().map(|method| {
        let (name, variant, path) = (&method.name, &method.variant, &method.path);
        if method.client && method.server {
            quote! {
                #path => {
                    let output = self.0.#name(output::BidiRequest {
                        stream_id: start.entry().key().id(), head: &head,
                    });
                    *start.response().metadata_mut() = output.metadata;
                    drop(head);
                    start.finish(
                        Call::#variant(output::Producer::new(
                            output.messages, output.trailers, output.status,
                        )),
                        None,
                        handler::Production::Ready,
                    )
                }
            }
        } else if method.server {
            quote!(#path => { start.finish(Call::#variant(None), Some(head), handler::Production::Idle) })
        } else {
            quote!(#path => { start.finish(Call::#variant, Some(head), handler::Production::Idle) })
        }
    });
    let messages = methods.iter().filter(|m| m.client && m.server).map(|method| {
        let variant = &method.variant;
        let codec = method.codec();
        let (input, output) = (&method.input, &method.output);
        quote! {
            Call::#variant(producer) => {
                match #codec.decode(&_message) {
                    Ok(message) => output::Bidi::<grpc::encode::Prost<#output, #input>>::message(&mut producer.source, message),
                    Err(status) => _response.finish_with(status),
                }
            }
        }
    });
    let trailers = methods
        .iter()
        .filter(|m| m.client && m.server)
        .map(|method| {
            let variant = &method.variant;
            let (input, output) = (&method.input, &method.output);
            quote! {
                Call::#variant(producer) =>
                    output::Bidi::<grpc::encode::Prost<#output, #input>>::trailers(
                        &mut producer.source, _trailers,
                    ),
            }
        });
    let requests = methods.iter().filter_map(Method::request);
    let inactive = methods.iter().any(|m| !(m.client && m.server)).then(|| {
        quote! {
            _ => _response.finish_with(grpc::Status::from_code(grpc::Code::Internal)),
        }
    });
    let live_request = methods.iter().any(|m| m.client && m.server).then(|| {
        quote! {
            _ => {
                _response.finish_with(grpc::Status::from_code(grpc::Code::Internal));
                drop(_request);
                handler::Production::Idle
            }
        }
    });
    let inactive_trailers = methods.iter().any(|m| !(m.client && m.server)).then(|| {
        quote! {
            _ => {
                _response.finish_with(grpc::Status::from_code(grpc::Code::Internal));
                drop(_trailers);
            }
        }
    });
    let outputs = methods.iter().filter(|m| m.server).map(|method| {
        let variant = &method.variant;
        let codec = method.codec();
        let selected = if method.client {
            quote!(Call::#variant(producer))
        } else {
            quote!(Call::#variant(Some(producer)))
        };
        quote!(#selected => producer.turn(&mut #codec, _timer, response))
    });
    let inactive_output = methods.iter().any(|m| !(m.client && m.server)).then(|| {
        quote! {
            _ => {
                response.finish_with(grpc::Status::from_code(grpc::Code::Internal));
                handler::OutputState::Complete
            }
        }
    });
    quote! {
        pub trait Service { #(#declarations)* }
        pub struct Server<S>(pub S);
        pub enum Call #generic { #(#variants),* }

        impl<'r, 'd, S: Service, O: Copy + Eq + 'd> run::Business<'r, 'd, O> for Server<S> {
            type Call = Call #args;
            type Timer = timers::Off;
            type Storage = runtime::state::storage::raw::Lazy<
                runtime::state::Store<'r, 'd, Self::Call, Self::Timer>,
            >;
            type Request = handler::Production;
            type Completion = std::convert::Infallible;
            const BUFFERED: bool = #buffered;
            const TASKS: bool = false;
            const COMPLETION: Option<Self::Completion> = None;
            fn start(
                &mut self,
                _: &mut app::Turn<'_, '_, 'd, O>,
                head: grpc::protocol::request::Head,
                mut start: run::Start<'_, 'r, '_, 'd, Self::Call>,
            ) {
                match head.path() {
                    #(#start,)*
                    _ => {
                        start.response().finish_with(grpc::Status::from_code(grpc::Code::Unimplemented));
                    }
                }
            }

            fn request(
                &mut self,
                _: &mut app::Turn<'_, '_, 'd, O>,
                _: runtime::state::active::Entry<'r>,
                call: &mut Self::Call,
                _request: service::Request<'_, 'd>,
                _response: &mut service::Response<'_>,
            ) -> Self::Request {
                match call { #(#requests,)* #live_request }
            }

            fn frame(
                &mut self,
                call: &mut Self::Call,
                _message: grpc::message::Frame<'d>,
                _response: &mut service::Response<'_>,
            ) {
                match call { #(#messages)* #inactive }
            }

            fn trailers(
                &mut self,
                call: &mut Self::Call,
                _trailers: grpc::metadata::Decoded,
                _response: &mut service::Response<'_>,
            ) {
                match call { #(#trailers)* #inactive_trailers }
            }

            fn produce(
                &mut self,
                call: &mut Self::Call,
                _timer: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
                response: &mut service::Response<'_>,
            ) -> handler::OutputState {
                match call { #(#outputs,)* #inactive_output }
            }

            fn completed(
                &mut self,
                proof: Self::Completion,
                _: &mut Self::Call,
                _: &mut service::Response<'_>,
            ) {
                match proof {}
            }
        }
    }
}
