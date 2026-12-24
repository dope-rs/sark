/// ```compile_fail
/// #[derive(sark::Cookie)]
/// #[cookie("theme")]
/// struct Theme(#[cookie("look")] String);
/// ```
pub(super) fn derive(item: syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    use crate::{
        item::{held, lifetime, name, single, stray, traits},
        paths,
    };
    use proc_macro2::Literal;
    use syn::Data;
    let root = paths::sark()?;
    let traits = traits(&quote::quote!(#root::request), quote::quote!());
    let id = &item.ident;
    let Data::Struct(data) = &item.data else {
        return Err(wrong(id));
    };
    let field = single(&data.fields).ok_or_else(|| wrong(id))?;
    stray(&field.attrs, "cookie", "the struct")?;
    let ty = &field.ty;
    let name = name(&item.attrs, "cookie")?
        .ok_or_else(|| syn::Error::new_spanned(id, "missing cookie name"))?;
    let text = Literal::byte_string(name.as_bytes());
    let life = lifetime(&item)?;
    let held = held(&root, !item.generics.params.is_empty());
    let (head, args, tail) = item.generics.split_for_impl();
    Ok(quote::quote! {
        impl #head #id #args #tail {
            pub const NAME: #root::head::Name = #root::head::Name::new(#name);
        }
        impl<#life> #root::head::Fields<#life> for #id #args #tail {
            const COOKIES: #root::head::List = #root::head::List::new(&[#root::head::Name::new(#name)]);
            const NUMBERS: bool = true;
            type Slots = #root::head::Slot<#ty>;
            #held

            #[inline(always)]
            fn crumb<const BLANK: bool>(__slot: &mut Self::Slots, __crumb: &#life [u8])
                -> ::std::ops::ControlFlow<()>
            {
                #[allow(unused_imports)]
                #traits
                if !__slot.is_free() {
                    return ::std::ops::ControlFlow::Break(());
                }
                let Some(__text) = #root::request::By::<#ty>::NEW.piece::<BLANK>(__crumb, #text) else {
                    return ::std::ops::ControlFlow::Continue(());
                };
                #root::request::By::<#ty>::NEW.put(__slot, __text);
                ::std::ops::ControlFlow::Break(())
            }
        }
        impl<#life> #root::request::Argument<#life> for #id #args #tail {
            fn take(_: &#root::request::Request<#life>, __slot: Self::Slots)
                -> ::std::result::Result<Self, #root::Refusal>
            {
                __slot.take().map(Self).map_err(|cause| {
                    #root::Refusal::Wrong(#root::request::Wrong { name: #name, cause })
                })
            }
        }
    })
}

fn wrong(id: &syn::Ident) -> syn::Error {
    syn::Error::new_spanned(id, "expected a single-field tuple struct")
}
