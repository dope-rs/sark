use crate::routes;

#[derive(Default)]
pub(super) struct Jobs {
    routes: proc_macro2::TokenStream,
    pub(super) cases: proc_macro2::TokenStream,
    arms: proc_macro2::TokenStream,
}

impl Jobs {
    /// what stands before the arguments of a page that waits, and behind them
    pub(super) fn add(
        &mut self,
        names: &crate::routes::Names,
        (page, case): (&routes::Page, &syn::Ident),
        plan: &routes::plan::Plan<'_>,
        mut run: proc_macro2::TokenStream,
        asks: &proc_macro2::TokenStream,
    ) -> [proc_macro2::TokenStream; 2] {
        use quote::format_ident;
        let crate::routes::Names {
            app,
            fiber,
            job,
            sark,
            log,
            ..
        } = names;
        let view = names.view();
        let shape = names.page(case);
        let shape = quote::quote!(<#shape as #sark::Page<'static, #app>>::SHAPE);
        let id = format_ident!("{job}{case}");
        let routes::plan::Plan {
            route, code, facts, ..
        } = plan;
        let (types, values, late) = (&code.types, &code.values, &code.late);
        let ty = &page.reply.ty;
        let mut reply = quote::quote!(#ty);
        let mut keep = proc_macro2::TokenStream::new();
        let mut kept = proc_macro2::TokenStream::new();
        let mut save = proc_macro2::TokenStream::new();
        let mut load = proc_macro2::TokenStream::new();
        let mut send = proc_macro2::TokenStream::new();
        let mut owe = proc_macro2::TokenStream::new();
        let asked = quote::quote!((const { #asks } && __req.head.wants.is_some()));
        let mut again = quote::quote!(#asked.then(|| __req.keep(__seen)).and_then(Result::ok));
        if facts.keeps {
            keep = quote::quote! {
                let __kept = match __req.keep(__seen) {
                    Ok(kept) => kept,
                    Err(error) => {
                        let sent = #sark::Response::send(error, __out);
                        return ::std::ops::ControlFlow::Continue(sent);
                    }
                };
                let __again = #asked.then(|| __kept.clone());
            };
            again = quote::quote!(__again);
            kept = quote::quote!(::std::rc::Rc<#sark::head::Kept>,);
            save = quote::quote!(__kept,);
            let peer = if facts.peer {
                keep.extend(quote::quote!(let __peer = *__req.peer;));
                kept.extend(quote::quote!(Option<::std::net::SocketAddr>,));
                save.extend(quote::quote!(__peer,));
                quote::quote!(&__peer)
            } else {
                quote::quote!(&None)
            };
            let link = if facts.guarded {
                keep.extend(quote::quote!(let __link = __req.link.cloned();));
                kept.extend(quote::quote!(Option<::std::rc::Rc<#sark::Link>>,));
                save.extend(quote::quote!(__link,));
                quote::quote!(__link.as_ref())
            } else {
                quote::quote!(None)
            };
            load.extend(quote::quote! {
                let __req = &#sark::request::Request {
                    head: &__kept.head(), body: (&__kept).into(), peer: #peer, link: #link,
                    room: ::std::cell::Cell::new(usize::MAX),
                };
            });
            let held = &code.held;
            if !held.is_empty() {
                let refusal = if facts.errors {
                    quote::quote!(Ok(Err(refusal)))
                } else {
                    quote::quote!(Err(refusal))
                };
                load.extend(quote::quote! {
                    let __bill = ::std::mem::needs_drop::<(#held)>().then(#fiber::page::Bill::here);
                    let __near = __bill.as_ref().map(|bill| bill.on(__req));
                    let __req = __near.as_ref().unwrap_or(__req);
                });
                owe.extend(quote::quote! {
                    let _loan = match __bill.map(|bill| bill.owe(__req)).transpose() {
                        Ok(loan) => loan,
                        Err(refusal) => return #refusal,
                    };
                });
            }
        }
        if facts.refuses {
            reply = quote::quote!(::std::result::Result<#reply, #sark::Refusal>);
            run = quote::quote!(Ok(#run));
            let error = plan.error(&quote::quote!(error));
            send = quote::quote!(let reply = match reply {
                Ok(value) => value,
                Err(error) => return #sark::Response::send(#error, out),
            };);
        }
        if facts.errors {
            let error = match &plan.rpc {
                Some(rpc) => {
                    let grpc = &rpc.grpc;
                    quote::quote!(#grpc::Status)
                }
                None => quote::quote!(#sark::Error),
            };
            reply = quote::quote!(::std::result::Result<#reply, #error>);
            run = quote::quote!(Ok(#run));
            send = quote::quote! {
                let reply = match reply {
                    Ok(value) => value,
                    Err(error) => {
                        let sent = #sark::Response::send(error, out);
                        return sent.told::<#log>(#route);
                    }
                };
                #send
            };
        }
        let value = quote::quote!(reply);
        let last = match &plan.rpc {
            Some(rpc) => rpc.reply(sark, &value, &quote::quote!(out)),
            None => {
                let out = page.reply.out(sark, &quote::quote!(out));
                quote::quote!(#sark::Response::send(reply, #out))
            }
        };
        let is_bare = late.is_empty() && !(facts.keeps || facts.refuses || facts.errors);
        let own = code.own.as_ref().filter(|_own| is_bare);
        let make = match own {
            Some(own) => quote::quote! {
                fn make<'l>(
                    (__app, #values): Self::Input, fiber: &'l mut #fiber::dope_fiber::Frame,
                ) -> impl ::std::future::Future<Output = Self::Output<'l>> where Self: 'l {
                    #own
                }
            },
            None => quote::quote! {
                async fn make<'l>(
                    (__app, #values #save): Self::Input,
                    fiber: &'l mut #fiber::dope_fiber::Frame,
                ) -> Self::Output<'l> where Self: 'l {
                    #load
                    #late
                    #owe
                    #run
                }
            },
        };
        self.routes.extend(quote::quote! {
            struct #id<'d>(::std::marker::PhantomData<&'d #app>);
            impl<'d> #fiber::dope_fiber::place::Make for #id<'d> {
                type Input = (&'d #app, #types #kept);
                type Output<'l> = #reply where Self: 'l;

                #make
            }
            impl<'d> #fiber::page::Route for #id<'d> {
                #[inline(always)]
                fn send<'l, C: #sark::reply::Carrier>(
                    reply: Self::Output<'l>, out: #sark::reply::Out<'_, C>,
                ) -> #sark::reply::Sent where Self: 'l {
                    #send
                    #last.told::<#log>(#route)
                }
            }
        });
        let place = quote::quote!(#fiber::dope_fiber::place);
        let grpc = plan.rpc.as_ref().map(|rpc| &rpc.grpc);
        let limit = grpc.map(|_grpc| format_ident!("late"));
        let limit = limit.as_slice();
        let arm = quote::quote! {
            #view::#case { slot, debt, #(#limit,)* } => {
                if const { E::WIRE && !#shape.has_flow() } {
                    return Poll::Pending;
                }
                #(
                    if #limit.is_past(turn.now()) {
                        self.set(Self::Blank);
                        let sent = ends.say(#grpc::Status::late(), turn);
                        return Poll::Ready(sent.told::<#log>(#route));
                    }
                    turn.by(*#limit);
                )*
                let sent = ::std::task::ready!(#fiber::page::Polls::poll(slot, turn, ends));
                debt.set(None);
                Poll::Ready(sent)
            },
        };
        self.cases.extend(quote::quote! {
            #case {
                #[pin] slot: #place::Cell<'d, #id<'d>, { <#id<'static> as #place::Make>::SIZE }>,
                debt: #fiber::page::Debt<{ ::std::mem::needs_drop::<(#types)>() as usize }>,
                #(#limit: #sark::Due,)*
            },
        });
        self.arms.extend(arm);
        let seat = quote::quote! {
            let __seat: Option<#sark::Seat<'_, 'd, _>> = __seat.into();
            let Some(#sark::Seat { work: ((__still, __asks), _), seen: __seen }) = __seat else {
                return ::std::ops::ControlFlow::Break(#sark::Wait::NONE);
            };
            let __bill = ::std::mem::needs_drop::<(#types)>().then(|| #fiber::page::Bill::new(__seen));
            let __near = __bill.as_ref().map(|bill| bill.on(__req));
            let __req = __near.as_ref().unwrap_or(__req);
        };
        let start = quote::quote! {
            let __loan = match __bill.map(|bill| bill.pay(__req, __seen)).transpose() {
                Ok(loan) => loan.flatten(),
                Err(error) => {
                    let sent = #sark::Response::send(error, __out);
                    return ::std::ops::ControlFlow::Continue(sent);
                }
            };
            #keep
            let (mut __job, __used) = __still.parts();
            if !matches!(*__job, #job::#case { .. }) {
                __job.set(#job::#case {
                    slot: Default::default(), debt: Default::default(), #(#limit: #sark::Due::NONE,)*
                });
            }
            let #view::#case { slot, debt, #(#limit,)* } = __job.as_mut().project() else {
                return ::std::ops::ControlFlow::Break(#sark::Wait::NONE);
            };
            #(*#limit = __time.map_or(#sark::Due::NONE, |left| __seen.now.after(left.into()));)*
            let __input = (__app, #values #save);
            if const { #shape.has_flow() } {
                slot.begin(__input);
                debt.set(__loan);
                *__used = #fiber::dope_manifold::keep::Use::Live;
                return ::std::ops::ControlFlow::Break(#sark::Wait::NONE);
            }
            match #fiber::page::Route::call(
                (slot, __input), __host, (__asks, &mut *__used), __seen, __out,
            ) {
                ::std::ops::ControlFlow::Break(__due) => {
                    debt.set(__loan);
                    ::std::ops::ControlFlow::Break(#sark::Wait {
                        due: __due #(.min(*#limit))*, kept: #again,
                    })
                }
                ::std::ops::ControlFlow::Continue(__sent) => {
                    match #fiber::page::Job::over(__job, __used, __sent, (__host.disk(), __seen)) {
                        ::std::task::Poll::Ready(__sent) => ::std::ops::ControlFlow::Continue(__sent),
                        ::std::task::Poll::Pending => ::std::ops::ControlFlow::Break(#sark::Wait {
                            due: #sark::Due::NONE, kept: #again,
                        }),
                    }
                }
            }
        };
        [seat, start]
    }

    pub(super) fn write(&self, names: &crate::routes::Names) -> proc_macro2::TokenStream {
        let crate::routes::Names {
            log,
            fiber,
            job,
            sark,
            ..
        } = names;
        let view = names.view();
        let Self {
            routes,
            cases,
            arms,
        } = self;
        quote::quote! {
            #routes
            #fiber::pin_project_lite::pin_project! {
                #[derive(Default)]
                #[project = #view]
                pub enum #job<'d> {
                    #[default]
                    Blank,
                    Pump { pump: #fiber::page::Pump },
                    #cases
                }
            }
            impl #fiber::page::Polls for #job<'_> {
                #[inline(always)]
                fn poll<E: #fiber::page::Ends>(
                    mut self: ::std::pin::Pin<&mut Self>, turn: &mut #fiber::dope_fiber::Turn<'_>,
                    ends: E,
                ) -> ::std::task::Poll<#sark::reply::Sent> {
                    use ::std::task::Poll;
                    match self.as_mut().project() {
                        #view::Blank => {
                            Poll::Ready(ends.say(#sark::Status::INTERNAL_SERVER_ERROR, turn))
                        }
                        #view::Pump { pump } => {
                            let sent = ::std::task::ready!(pump.poll::<#log, E>(turn, ends));
                            self.set(Self::Blank);
                            Poll::Ready(sent)
                        }
                        #arms
                    }
                }
            }
            impl #fiber::page::Job for #job<'_> {
                fn pump(pump: #fiber::page::Pump) -> Self {
                    Self::Pump { pump }
                }
            }
        }
    }
}
