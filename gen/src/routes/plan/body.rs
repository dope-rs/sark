use crate::routes;

/// what a page and its layers do with the body of a request
pub(in crate::routes) struct Body {
    most: proc_macro2::TokenStream,
    /// the kinds that are taken, those of the layers in front
    media: Vec<proc_macro2::TokenStream>,
    /// for each of them whether it reads the body itself
    reads: Vec<proc_macro2::TokenStream>,
    layers: usize,
    writes: Vec<proc_macro2::TokenStream>,
    pipes: Vec<proc_macro2::TokenStream>,
    /// the attribute that has said it
    explicit: Option<String>,
}

impl Body {
    pub(super) fn new(most: &proc_macro2::TokenStream) -> Self {
        Self {
            most: most.clone(),
            media: Vec::new(),
            reads: Vec::new(),
            layers: 0,
            writes: Vec::new(),
            pipes: Vec::new(),
            explicit: None,
        }
    }

    /// the layers are through, what follows is the page's
    pub(super) fn begin(&mut self) {
        self.layers = self.media.len();
    }

    pub(super) fn write(&mut self, writes: proc_macro2::TokenStream) {
        self.writes.push(writes);
    }

    pub(super) fn pipe(&mut self, pipes: proc_macro2::TokenStream) {
        self.pipes.push(pipes);
    }

    pub(super) fn take(
        &mut self,
        media: proc_macro2::TokenStream,
        reads: proc_macro2::TokenStream,
    ) {
        self.media.push(media);
        self.reads.push(reads);
    }

    /// `body`, `json` or `form` at an argument; only a form may be read twice
    pub(super) fn say(
        &mut self,
        req: &proc_macro2::TokenStream,
        kind: &str,
        name: &syn::Ident,
    ) -> syn::Result<()> {
        let before = self.explicit.replace(kind.to_owned());
        if before
            .as_ref()
            .is_some_and(|before| *before != kind || kind != "form")
        {
            use syn::Error;
            return Err(Error::new_spanned(
                name,
                "expected one body argument or multiple form fields",
            ));
        }
        if before.is_none() {
            let media = match kind {
                "json" => quote::quote!(Json),
                "form" => quote::quote!(Form),
                _ => quote::quote!(Any),
            };
            self.take(
                quote::quote!(Some(#req::Media::#media)),
                quote::quote!(false),
            );
        }
        Ok(())
    }

    pub(in crate::routes) fn kind(
        &self,
        sark: &proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        let (layers, own) = self.media.split_at(self.layers);
        match (layers, own) {
            ([], []) => quote::quote!(None),
            ([], [one]) => one.clone(),
            _ => quote::quote!(const {
                let mut body: Option<#sark::request::Media> = None;
                #(if let Some(kind) = #own {
                    assert!(body.is_none(), "Declare only one body argument.");
                    body = Some(kind);
                })*
                #(if body.is_none() {
                    body = #layers;
                })*
                body
            }),
        }
    }

    /// is the body read as it comes: then by one alone
    ///
    /// ```compile_fail,E0080
    /// #[derive(sark::Server)]
    /// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
    /// struct Shop;
    ///
    /// #[sark::routes]
    /// impl Shop {
    ///     #[sark::layer]
    ///     fn signed(body: sark::request::Body<'_>) -> sark::Result<()> {
    ///         Ok(())
    ///     }
    ///
    ///     #[post("/")]
    ///     #[layer(Self::signed)]
    ///     async fn parts(parts: fiber::Upload) {}
    /// }
    /// ```
    pub(in crate::routes) fn reads(&self, guarded: bool) -> proc_macro2::TokenStream {
        let (media, reads) = (&self.media, &self.reads);
        let takes = self.takes(guarded);
        quote::quote!(const {
            let all = 0 #(+ (#media.is_some() || #reads) as usize)*;
            let reads = false #(|| #reads)*;
            assert!(!reads || all == 1, "Take the body only once where it is read as it comes.");
            reads || #takes
        })
    }

    pub(in crate::routes) fn writes(&self) -> proc_macro2::TokenStream {
        let writes = &self.writes;
        quote::quote!(const {
            let writes = 0 #(+ #writes as usize)*;
            assert!(writes <= 1, "Take only one part of the message that writes its answer.");
            writes != 0
        })
    }

    pub(in crate::routes) fn pipes(&self) -> proc_macro2::TokenStream {
        let pipes = &self.pipes;
        quote::quote!(const { false #(|| #pipes)* })
    }

    /// is the body left for the page, because only a layer has said what it is
    fn takes(&self, guarded: bool) -> proc_macro2::TokenStream {
        if !guarded {
            return quote::quote!(false);
        }
        let (layers, own) = self.media.split_at(self.layers);
        let reads = &self.reads;
        quote::quote! {
            (false #(|| (#own).is_some())*) && !(false #(|| (#layers).is_some())* #(|| #reads)*)
        }
    }

    pub(super) fn gather(&self, names: &routes::Names, guarded: bool) -> proc_macro2::TokenStream {
        let routes::Names { sark, fiber, .. } = names;
        let (takes, most) = (self.takes(guarded), &self.most);
        quote::quote! {
            let __bytes;
            let __body = if const { #takes } {
                __bytes = match #fiber::Upload::whole(#most, fiber).await {
                    Ok(bytes) => bytes,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                #sark::request::Body::new(__bytes.as_ref())
            } else {
                __req.body
            };
            let __req = &#sark::request::Request {
                body: __body, room: __req.room.clone(), ..*__req
            };
        }
    }
}
