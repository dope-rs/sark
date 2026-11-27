use syn::parse;

#[derive(Default)]
pub(crate) struct Args {
    pub(super) request: Option<syn::Type>,
    pub(super) target: Option<syn::TypePath>,
}

impl parse::Parse for Args {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        if input.is_empty() {
            return Ok(Self::default());
        }
        if input.peek(syn::Token![impl]) {
            input.parse::<syn::Token![impl]>()?;
            let target = input.parse()?;
            if !input.is_empty() {
                return Err(input.error("unexpected handler argument after impl target"));
            }
            return Ok(Self {
                request: None,
                target: Some(target),
            });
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
        Ok(Self {
            request: Some(request),
            target: None,
        })
    }
}
