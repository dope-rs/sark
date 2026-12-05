use syn::parse;

pub(crate) enum Args {
    Signature,
    Request(syn::Type),
    Target(syn::TypePath),
}

impl parse::Parse for Args {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        if input.is_empty() {
            return Ok(Self::Signature);
        }
        if input.peek(syn::Token![impl]) {
            input.parse::<syn::Token![impl]>()?;
            let target = input.parse()?;
            if !input.is_empty() {
                return Err(input.error("unexpected handler argument after impl target"));
            }
            return Ok(Self::Target(target));
        }
        let name: syn::Ident = input.parse()?;
        if name != "request" {
            return Err(syn::Error::new(
                name.span(),
                "expected `request = Type` or `impl Type`",
            ));
        }
        input.parse::<syn::Token![=]>()?;
        let request = input.parse()?;
        if !input.is_empty() {
            return Err(input.error("unexpected handler argument"));
        }
        Ok(Self::Request(request))
    }
}
