use crate::routes::rpc;

/// what a page asks of the head of its request
#[derive(Default)]
pub(in crate::routes) struct Asks {
    slots: Vec<(syn::Ident, proc_macro2::TokenStream)>,
    /// for each part of the path whether it is taken as a number
    pub(in crate::routes) numbers: Vec<proc_macro2::TokenStream>,
}

impl Asks {
    pub(in crate::routes) fn write(
        &self,
        rpc: Option<&rpc::Rpc>,
    ) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
        let mut kinds = quote::quote!(());
        let mut names = quote::quote!(());
        for (name, kind) in self.slots.iter().rev() {
            kinds = quote::quote!((#kind, #kinds));
            names = quote::quote!((#name, #names));
        }
        if let Some(rpc) = rpc {
            let grpc = &rpc.grpc;
            kinds = quote::quote!((#grpc::Call, #kinds));
            names = quote::quote!((__slots, #names));
        }
        (kinds, names)
    }

    pub(super) fn slot(
        &mut self,
        sark: &proc_macro2::TokenStream,
        slot: &syn::Ident,
        [early, kept]: [&proc_macro2::TokenStream; 2],
        late: bool,
    ) -> proc_macro2::TokenStream {
        if late {
            use quote::format_ident;
            let name = format_ident!("_{slot}");
            self.slots
                .push((name, quote::quote!(#sark::head::Later<#early>)));
            return quote::quote!(__req.head.read::<#kept>());
        }
        self.slots.push((slot.clone(), early.clone()));
        quote::quote!(#slot)
    }
}
