pub(crate) mod tokens;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{Error, Expr, ExprLit, Ident, ItemConst, Lit, Type};

pub(super) fn field_index(method: Ident, item: ItemConst) -> syn::Result<TokenStream> {
    let Type::Array(array) = item.ty.as_ref() else {
        return Err(Error::new_spanned(&item.ty, "expected a field group array"));
    };
    let Expr::Lit(ExprLit {
        lit: Lit::Int(count),
        ..
    }) = &array.len
    else {
        return Err(Error::new_spanned(
            &array.len,
            "expected a literal group count",
        ));
    };
    let groups = &item.ident;
    let group = &array.elem;
    let rows = 0..count.base10_parse::<usize>()?;
    let keys = rows.clone().map(|row| format_ident!("FIELD_{row}"));
    let entries = rows
        .clone()
        .zip(keys.clone())
        .map(|(row, key)| quote!(const #key: &[u8] = #groups[#row].name();));
    Ok(quote! {
        #item
        fn #method(name: &[u8]) -> Option<&'static #group> {
            #(#entries)*
            Some(match name {
                #(#keys => &#groups[#rows],)*
                _ => return None,
            })
        }
    })
}
