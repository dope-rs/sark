use std::convert::Infallible;

use dope::core::driver::route::Identity;
use dope::manifold::client::conn;
use dope::manifold::client::session::Input;
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;
use o3::base::cell::region;
use crate::protocol::codec::Codec;

use crate::{
    channel::Port,
    config::report,
    dynamic::{channel, origin},
};

#[doc(hidden)]
pub trait Kind<'d, ID: Identity> {
    type Error;
    type Failure;
    type State;
    type Tag;

    fn codec(&self) -> &Codec;

    fn input(
        &self,
        id: conn::Id<'d, ID>,
        input: Input,
        close: conn::CloseStatus,
        region: &mut region::Token<region::Identity<'d>>,
    );
}

impl<'w, 'd, ID: Identity, W: wire::Spec + 'w, F: 'w> Kind<'d, ID>
    for Port<'w, 'd, ID, W, F>
where
    F: report::raw::Policy<terminal::Error<'w, W>>,
{
    type Error = terminal::Error<'w, W>;
    type Failure = F;
    type State = F::State<'d>;
    type Tag = ();

    fn codec(&self) -> &Codec {
        &self.protocol.codec
    }

    fn input(
        &self,
        id: conn::Id<'d, ID>,
        input: Input,
        close: conn::CloseStatus,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        self.protocol.transport.input(id, input, close, region);
    }
}

impl<'d, ID: Identity> Kind<'d, ID>
    for channel::Port<'d, ID>
{
    type Error = Infallible;
    type Failure = report::Never;
    type State = <report::Never as report::raw::Policy<Infallible>>::State<'d>;
    type Tag = origin::Index<ID>;

    fn codec(&self) -> &Codec {
        &self.protocol.codec
    }

    fn input(
        &self,
        id: conn::Id<'d, ID>,
        input: Input,
        close: conn::CloseStatus,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        self.protocol.transport.input(id, input, close, region);
    }
}
