use crate::{
    json::{field, plan},
    runtime::paths::Paths,
};
use plan::encoding::Names;

pub(in crate::json) fn expand(
    paths: &Paths,
    item: &syn::ItemStruct,
    plan: &plan::Plan<'_>,
    marker: &syn::Ident,
    names: &Names,
) -> syn::Result<proc_macro2::TokenStream> {
    let syn::ItemStruct {
        ident: name,
        vis,
        generics,
        ..
    } = item;
    let ns_json = &paths.json;
    let scoped = quote::format_ident!("{}Scoped", name);
    let mapped = plan
        .fields
        .iter()
        .map(|source| {
            Ok(plan::JsonField {
                ident: source.ident.clone(),
                bind: source.bind.clone(),
                ty: source
                    .mode
                    .task_type(paths, &source.ty, &syn::parse_quote!('d))?,
                vis: source.vis.clone(),
                name: source.name.clone(),
                mode: source.mode,
            })
        })
        .collect::<syn::Result<Vec<_>>>()?;
    let shape = plan::Plan {
        mode: plan.mode,
        fields: mapped,
    };
    let decls = shape
        .fields
        .iter()
        .map(|field| {
            let ident = &field.ident;
            let ty = field::proof_type(paths, &field.ty, field.mode)?;
            let vis = &field.vis;
            Ok(quote::quote!(#vis #ident: #ty))
        })
        .collect::<syn::Result<Vec<_>>>()?;
    let mut req_gens = generics.clone();
    req_gens.params.insert(0, syn::parse_quote!('d));
    let (req_impl, req_ty, req_pred) = req_gens.split_for_impl();
    let (own_impl, owned_ty, own_pred) = generics.split_for_impl();
    let encode = shape.object(paths, &req_gens, quote::quote!(#scoped #req_ty), names)?;

    Ok(quote::quote! {
        #[doc(hidden)]
        #vis struct #scoped #req_impl #req_pred {
            #(#decls,)*
            #[doc(hidden)]
            pub #marker: ::core::marker::PhantomData<&'d ()>,
        }

        impl #own_impl #ns_json::segment::IntoRequest for #name #owned_ty #own_pred {
            type Request<'d> = #scoped #req_ty;
        }

        #encode
    })
}
