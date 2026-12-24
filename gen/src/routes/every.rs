use crate::routes;

pub(super) fn read(page: &mut routes::Page, attr: &syn::Attribute) -> syn::Result<()> {
    use syn::{Error, parse::ParseStream};
    let count = attr.parse_args_with(|input: ParseStream<'_>| {
        use syn::{Ident, Token};
        let key = input.parse::<Ident>()?;
        if key != "seconds" {
            return Err(Error::new(key.span(), "expected seconds = n"));
        }
        input.parse::<Token![=]>()?;
        input.parse()
    })?;
    if page.place.every.replace(count).is_some() {
        return Err(Error::new_spanned(
            attr,
            "expected only one #[every] per method",
        ));
    }
    Ok(())
}

pub(super) fn write(names: &routes::Names, pages: &[routes::Page]) -> proc_macro2::TokenStream {
    let routes::Names {
        app,
        fiber,
        job,
        server,
        log,
        ..
    } = names;
    let every = quote::quote!(#fiber::run::every);
    let place = quote::quote!(#fiber::dope_fiber::place);
    let chore = quote::quote!(#fiber::dope_manifold::chore);
    let idle = quote::quote!(#chore::Idle);
    let host = quote::quote!(#fiber::dope_fiber::resource::Host<
        'd, #server::Pools, #log,
    >);
    let mut code = proc_macro2::TokenStream::new();
    let mut types = quote::quote!(#idle<#host>);
    let mut values = quote::quote!(#idle::NEW);
    let mut used = quote::quote!(_);
    for page in pages {
        use quote::format_ident;
        let Some(count) = &page.place.every else {
            continue;
        };
        let name = &page.name;
        let text = name.to_string();
        let id = format_ident!("{job}{}", page.case);
        used = quote::quote!(host);
        code.extend(quote::quote! {
            struct #id<'d>(::std::marker::PhantomData<&'d #app>);
            impl<'d> #place::Make for #id<'d> {
                type Input = &'d #app;
                type Output<'l> = () where Self: 'l;

                async fn make<'l>(app: &'d #app, fiber: &'l mut #fiber::dope_fiber::Frame)
                where Self: 'l {
                    let done = app.#name(fiber).await;
                    #every::Outcome::told::<<#app as #fiber::run::Server>::Log>(done, #text);
                }
            }
        });
        types = quote::quote! {
            (
                #chore::Chores<'d, #fiber::dope_fiber::resource::chore::Every<
                    'd, #host, #id<'d>, (), #server::Asks<'d>,
                    { <#id<'static> as #place::Make>::SIZE },
                >>,
                #types
            )
        };
        values = quote::quote! {
            (
                #chore::Chores::new(
                    #fiber::dope_fiber::resource::chore::Every::new(const { #every::Span(#count).get() }, self, ()),
                    host,
                ),
                #values
            )
        };
    }
    quote::quote! {
        #code
        impl<'d> #every::Every<'d> for #app {
            type Jobs<N: #fiber::dope_manifold::worker::Nat> = #types;

            fn every<N: #fiber::dope_manifold::worker::Nat>(
                &'d self, #used: &mut #host,
            ) -> Self::Jobs<N> {
                #values
            }
        }
    }
}
