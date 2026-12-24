mod single;

/// so many fields are written in one go
const MOST: usize = 32;

/// the single fields of a message of prost, in the order of their numbers
pub(super) fn derive(item: syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    use crate::paths::grpc;
    use syn::Data;
    let grpc = grpc()?;
    let id = &item.ident;
    let Data::Struct(data) = &item.data else {
        use syn::Error;
        return Err(Error::new_spanned(id, "Expected a message of prost."));
    };
    let mut fields = Vec::new();
    for (at, field) in data.fields.iter().enumerate() {
        use crate::message::single::Single;
        fields.extend(Single::new(at, field)?);
    }
    fields.sort_by_key(|field| field.number);
    let reads = fields.iter().map(|field| field.read());
    let is_flat = fields.len() == data.fields.len() && fields.iter().all(|field| !field.is_odd);
    let writes = if is_flat && fields.len() <= MOST {
        let writes = fields.iter().map(|field| field.write(&grpc));
        quote::quote!(#grpc::Sink::take(to, [#(#writes),*]))
    } else {
        quote::quote!(::std::result::Result::Err(to))
    };
    let (head, args, tail) = item.generics.split_for_impl();
    Ok(quote::quote! {
        impl #head #grpc::Front for #id #args #tail {
            #[inline(always)]
            fn front(&mut self, fields: &mut #grpc::Fields<'_>) {
                #(#reads)*
            }

            #[inline(always)]
            fn fields<S: #grpc::Sink>(&self, to: S) -> ::std::result::Result<S::Sent, S> {
                #writes
            }
        }
    })
}
