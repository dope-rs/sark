use crate::routes;

#[derive(Default)]
pub(super) struct Helds(Vec<syn::Ident>);

impl Helds {
    pub(super) fn add(
        &mut self,
        names: &routes::Names,
        (layers, page): (&[&routes::Page], &routes::Page),
        case: &syn::Ident,
    ) -> proc_macro2::TokenStream {
        if !page.has_body() || page.args.is_empty() && layers.iter().all(|p| p.args.is_empty()) {
            return proc_macro2::TokenStream::new();
        }
        let routes::Names {
            sark, app, held, ..
        } = names;
        let id = names.page(case);
        let is_told = names.told();
        self.0.push(case.clone());
        let page = quote::quote!(<#id as #sark::Page<'static, #app>>);
        let kept = quote::quote!(<#page::Asks<'static> as #sark::head::Fields<'static>>);
        quote::quote! {
            const HOLDS: bool = !#is_told && #page::SHAPE.is_whole() && !#page::SHAPE.terms
                && <#kept::Held as #sark::head::Held<#kept::Slots>>::OWNS;

            fn hold(self, held: #page::Held) -> Option<#held> {
                Some(#held::#case(held))
            }
        }
    }

    pub(super) fn write(&self, names: &routes::Names) -> [proc_macro2::TokenStream; 2] {
        let routes::Names {
            sark, app, held, ..
        } = names;
        let cases = &self.0;
        if cases.is_empty() {
            return [
                proc_macro2::TokenStream::new(),
                quote::quote! {
                    type Held = #sark::head::Reads;

                    fn whole<V: #sark::Again<'d, Self>>(held: Self::Held, _: V) -> V::Out {
                        match held {}
                    }
                },
            ];
        }
        let pages: Vec<_> = cases.iter().map(|case| names.page(case)).collect();
        let decl = quote::quote! {
            pub enum #held {
                #(#cases(<#pages as #sark::Page<'static, #app>>::Held),)*
            }
        };
        let whole = quote::quote! {
            type Held = #held;

            #[inline(always)]
            fn whole<V: #sark::Again<'d, Self>>(held: #held, visit: V) -> V::Out {
                match held { #(#held::#cases(held) => visit.page(#pages, held),)* }
            }
        };
        [decl, whole]
    }
}
