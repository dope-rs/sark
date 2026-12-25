/// what it gives back, `still` for as long as the program lives, `made` by a layer, `status` if it goes well
pub(super) struct Reply {
    pub(super) ty: syn::Type,
    pub(super) still: Option<syn::Type>,
    pub(super) made: Option<syn::Type>,
    pub(super) status: Option<syn::Expr>,
    pub(super) plain: bool,
}

impl Reply {
    /// where it goes, with the status of its route
    pub(super) fn out(
        &self,
        sark: &proc_macro2::TokenStream,
        out: &proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        match &self.status {
            Some(code) => quote::quote!(#out.status(const { #sark::Status::fixed::<{ #code }>() })),
            None => out.clone(),
        }
    }

    /// a status is said once, and only where there is one to say
    ///
    /// ```compile_fail,E0080
    /// #[derive(sark::Server)]
    /// #[server(inputs = std::net::SocketAddr, h1 = *inputs)]
    /// struct Shop;
    ///
    /// #[sark::routes]
    /// impl Shop {
    ///     #[post("/", status = 201)]
    ///     fn add() -> (sark::Status, &'static str) {
    ///         (sark::Status::ACCEPTED, "later")
    ///     }
    /// }
    /// ```
    pub(super) fn bounds(
        &self,
        sark: &proc_macro2::TokenStream,
    ) -> syn::Result<Option<proc_macro2::TokenStream>> {
        let Some(code) = &self.status else {
            return Ok(None);
        };
        use crate::is_in;
        let ty = self.still.as_ref().unwrap_or(&self.ty);
        if is_in(quote::quote!(#ty), "impl") {
            use syn::Error;
            return Err(Error::new_spanned(
                ty,
                "name the type of an answer whose route says its status",
            ));
        }
        let kind = quote::quote!(<#ty as #sark::Response<_>>);
        Ok(Some(quote::quote! {
            assert!(!shape.writes, "Leave `status` out where the answer goes out in pieces: it is a 200.");
            assert!(!#kind::SAYS && !#kind::ASKS, "Leave `status` out where the answer says its own.");
            assert!(
                !#sark::Status::fixed::<{ #code }>().is_bare() || #kind::MOST == 0,
                "Give `()` where the status of the route has no body."
            );
        }))
    }
}
