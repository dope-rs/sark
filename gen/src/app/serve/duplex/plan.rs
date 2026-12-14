use proc_macro2::TokenStream;
use quote::quote;
use syn::visit::Visit;

use crate::{app::spec, runtime::paths::Paths, types::Names};

#[derive(Clone, Copy)]
pub(in crate::app::serve) struct Id(usize);

#[derive(Clone, Copy)]
pub(in crate::app::serve) enum State {
    Disabled,
    Enabled,
}

#[derive(Clone, Copy)]
pub(in crate::app::serve) enum Connect {
    Disabled,
    Enabled,
}

impl State {
    pub(in crate::app::serve) fn input_type(self, paths: &Paths) -> proc_macro2::TokenStream {
        let ns_fiber = &paths.fiber;
        match self {
            Self::Enabled => {
                quote::quote!(#ns_fiber::dope::manifold::app::receive::Delivery<#ns_fiber::dope::manifold::app::receive::Scoped, true, true>)
            }
            Self::Disabled => {
                quote::quote!(#ns_fiber::dope::manifold::app::receive::Delivery<#ns_fiber::dope::manifold::app::receive::Borrowed, false, true>)
            }
        }
    }

    pub(in crate::app::serve) fn retention(self, paths: &Paths) -> proc_macro2::TokenStream {
        let ns_fiber = &paths.fiber;
        match self {
            Self::Disabled => quote::quote!(()),
            Self::Enabled => quote::quote!(#ns_fiber::dope::manifold::app::receive::limits::Budget),
        }
    }

    pub(in crate::app::serve) fn config(self, paths: &Paths) -> proc_macro2::TokenStream {
        let ns_fiber = &paths.fiber;
        let budget = self.retention(paths);
        quote::quote!(#ns_fiber::Config<#budget>)
    }

    pub(in crate::app::serve) fn stamp(
        self,
        clock: proc_macro2::TokenStream,
        budget: proc_macro2::TokenStream,
        scratch: Option<proc_macro2::TokenStream>,
    ) -> proc_macro2::TokenStream {
        let scratch = scratch.map(|scratch| quote::quote!(, #scratch));
        match self {
            Self::Disabled => clock,
            Self::Enabled => quote::quote!((#clock, #budget #scratch)),
        }
    }
}

impl Id {
    pub(in crate::app::serve) fn index(self) -> usize {
        self.0
    }

    fn variant(self) -> syn::Ident {
        let slot = self.0;
        quote::format_ident!("__Route{slot:04}")
    }
}

impl Connect {
    pub(in crate::app::serve) fn register(self, entry: &spec::Entry) -> Self {
        match (self, &entry.protocol) {
            (Self::Enabled, _) | (_, Some(_)) => Self::Enabled,
            (Self::Disabled, None) => Self::Disabled,
        }
    }
}

#[derive(Default)]
pub(in crate::app::serve) struct Session {
    pub(in crate::app::serve) ty: Option<TokenStream>,
    pub(in crate::app::serve) def: TokenStream,
    tag: Option<syn::Ident>,
    mux: bool,
}

pub(in crate::app::serve) struct Sessions {
    pub(in crate::app::serve) mux: Session,
    pub(in crate::app::serve) direct: Option<Session>,
}

/// Interns repeated registrations of each nominal duplex route family.
pub(in crate::app::serve) struct Plan<'spec> {
    spec: &'spec spec::Spec,
    set: Vec<(&'spec syn::TypePath, bool)>,
    connect: Connect,
    pub(in crate::app::serve) upgrade: bool,
}

impl<'spec> Plan<'spec> {
    pub(in crate::app::serve) fn new(spec: &'spec spec::Spec) -> Self {
        Self {
            spec,
            set: Vec::new(),
            connect: Connect::Disabled,
            upgrade: false,
        }
    }

    pub(in crate::app::serve) fn register(&mut self, entry: &'spec spec::Entry) -> Id {
        self.connect = self.connect.register(entry);
        let upgrade = entry.mode.is_upgrade();
        self.upgrade |= upgrade;
        for (slot, (route, enabled)) in self.set.iter_mut().enumerate() {
            if *route == &entry.route {
                *enabled |= !upgrade;
                return Id(slot);
            }
        }
        let id = Id(self.set.len());
        self.set.push((&entry.route, !upgrade));
        id
    }

    pub(in crate::app::serve) fn state(&self) -> State {
        match self.set.as_slice() {
            [] => State::Disabled,
            [_, ..] => State::Enabled,
        }
    }

    pub(in crate::app::serve) const fn connect(&self) -> Connect {
        self.connect
    }

    fn families(&self, mux: bool) -> impl Iterator<Item = (Id, &'spec syn::TypePath)> {
        self.set
            .iter()
            .enumerate()
            .filter_map(move |(slot, (route, enabled))| {
                (!mux || *enabled).then_some((Id(slot), *route))
            })
    }

    pub(in crate::app::serve) fn sessions(
        &self,
        paths: &Paths,
        env: &syn::Lifetime,
        h1: bool,
    ) -> Sessions {
        let split = self.set.iter().any(|family| !family.1);
        let suffix = if split { "TaskDuplex" } else { "Duplex" };
        let direct = (h1 && split).then(|| self.select(paths, env, false, "Duplex"));
        Sessions {
            mux: self.select(paths, env, true, suffix),
            direct,
        }
    }

    pub(in crate::app::serve) fn constructors(
        &self,
        paths: &Paths,
        env: &syn::Lifetime,
        params: &proc_macro2::TokenStream,
        issuer: &proc_macro2::TokenStream,
        bounds: &proc_macro2::TokenStream,
        choice: &Session,
    ) -> proc_macro2::TokenStream {
        let Some(output) = &choice.ty else {
            return TokenStream::new();
        };
        let core = &paths.core;
        let state = self.spec.state.ty();
        let value = self.spec.state_generics.ident("__session");
        self.families(choice.mux)
            .map(|(family, route)| {
                let slot = family.index();
                let session =
                    quote::quote!(<#route as #core::manifold::duplex::Route<#env, #state>>::Session);
                let wrapped = if let Some(ident) = &choice.tag {
                    let variant = family.variant();
                    quote!(#ident::#variant(#value))
                } else {
                    quote!(#value)
                };
                quote::quote! {
                    impl #params #core::manifold::duplex::Construct<#session, #slot> for #issuer
                    where #bounds {
                        type Output = #output;

                        fn construct(#value: #session) -> Self::Output {
                            #wrapped
                        }
                    }
                }
            })
            .collect()
    }

    fn select(&self, paths: &Paths, l_env: &syn::Lifetime, mux: bool, suffix: &str) -> Session {
        let mut choice = Session {
            mux,
            ..Session::default()
        };
        let mut families = self.families(mux);
        let Some(first) = families.next() else {
            return choice;
        };
        let symbols = &self.spec.state_generics;
        let ns_core = &paths.core;
        let state = self.spec.state.ty();
        let Some(second) = families.next() else {
            let route = first.1;
            choice.ty = Some(
                quote!(<#route as #ns_core::manifold::duplex::Route<#l_env, #state>>::Session),
            );
            return choice;
        };
        let (variants, routes): (Vec<_>, Vec<_>) = [first, second]
            .into_iter()
            .chain(families)
            .map(|(id, route)| (id.variant(), route))
            .unzip();
        let ident = quote::format_ident!("__{}{suffix}", self.spec.name);
        let driver = if matches!(self.spec.driver, spec::Driver::Present) {
            let mut names = Names::default();
            for bound in &symbols.predicates {
                names.visit_where_predicate(bound);
            }
            for route in &routes {
                names.visit_type_path(route);
            }
            names.has_driver().then(|| quote!('d,))
        } else {
            None
        };
        let [v_input, v_output, v_buf, v_pend, v_sess] =
            symbols.idents(["input", "output", "scratch", "pending", "session"]);
        let lives = &symbols.lifetimes;
        let decls = &symbols.parameters;
        let values = symbols.arguments();
        let clauses = &symbols.predicates;
        let bounds = quote! { #( #lives: #l_env, )* #( #clauses, )* };
        let route_b = quote!(#(#routes: #ns_core::manifold::duplex::Route<#l_env, #state>,)*);
        let ty = quote!(#ident<#l_env, #( #lives, )* #driver #values>);
        choice.def = quote! {
            #[doc(hidden)]
            enum #ident<#l_env, #( #lives, )* #driver #( #decls, )*>
            where
                #bounds
                #route_b
            {
                #( #variants(<#routes as #ns_core::manifold::duplex::Route<#l_env, #state>>::Session,), )*
            }

            impl<#l_env, #( #lives, )* 'd, #( #decls, )*>
                #ns_core::manifold::duplex::Session<'d>
                for #ty
            where
                #bounds
                'd: #l_env,
                #route_b
                #( <#routes as #ns_core::manifold::duplex::Route<#l_env, #state>>::Session: #ns_core::manifold::duplex::Session<'d>, )*
            {
                fn receive(
                    &mut self,
                    #v_input: #ns_core::o3::buffer::segments::raw::Data<'d, (), ::core::convert::Infallible>,
                    #v_output: #ns_core::o3::buffer::write::raw::Slice<'_, &mut ::core::primitive::usize>,
                    #v_buf: &mut ::std::vec::Vec<::core::primitive::u8>,
                    #v_pend: &mut ::core::option::Option<#ns_core::o3::buffer::segments::raw::Data<'d, (), ::core::convert::Infallible>>,
                ) -> #ns_core::manifold::duplex::Directive {
                    match self { #( Self::#variants(#v_sess) => #v_sess.receive(#v_input, #v_output, #v_buf, #v_pend), )* }
                }

                fn finish(&mut self, #v_output: #ns_core::o3::buffer::write::raw::Slice<'_, &mut ::core::primitive::usize>, #v_buf: &mut ::std::vec::Vec<::core::primitive::u8>, #v_pend: &mut ::core::option::Option<#ns_core::o3::buffer::segments::raw::Data<'d, (), ::core::convert::Infallible>>) -> #ns_core::manifold::duplex::Directive {
                    match self { #( Self::#variants(#v_sess) => #v_sess.finish(#v_output, #v_buf, #v_pend), )* }
                }

                fn activate(&mut self, #v_output: #ns_core::o3::buffer::write::raw::Slice<'_, &mut ::core::primitive::usize>, #v_buf: &mut ::std::vec::Vec<::core::primitive::u8>, #v_pend: &mut ::core::option::Option<#ns_core::o3::buffer::segments::raw::Data<'d, (), ::core::convert::Infallible>>) -> #ns_core::manifold::duplex::Directive {
                    match self { #( Self::#variants(#v_sess) => #v_sess.activate(#v_output, #v_buf, #v_pend), )* }
                }
            }
        };
        choice.ty = Some(ty);
        choice.tag = Some(ident);
        choice
    }
}
