use crate::{client, upgrade};
use dope_manifold::io;
use sark::{head, request};

#[derive(Default)]
struct Told<'a> {
    accept: Option<&'a [u8]>,
    is_bad: bool,
}

impl<'a> head::Fields<'a> for Told<'a> {
    const NAMES: head::List = head::List::of(&[
        "sec-websocket-accept",
        "sec-websocket-extensions",
        "sec-websocket-protocol",
    ]);

    type Slots = Self;
    type Held = head::Reads;

    fn file(told: &mut Self, at: usize, text: request::Text<'a>) {
        told.is_bad |= at != 0 || told.accept.replace(text.raw()).is_some();
    }
}

/// reads the answer to the upgrade; what a peer says before it does not count
pub(super) fn read(input: &mut io::Input<'_>, key: &upgrade::Key) -> Result<bool, client::Over> {
    loop {
        use crate::client::Fault;
        use sark::Verb;
        use sark_h1::ask::{Answer, Code};
        let answer = Answer::read::<Told<'_>>(input.bytes(), Verb::Get).map_err(Fault::Wire)?;
        let Some((answer, told)) = answer else {
            return Ok(false);
        };
        match answer.code {
            Code::Switch => {}
            Code::Info(_) => {
                input.take(answer.size);
                continue;
            }
            Code::Status(status) => return Err(client::Over::Refused(status)),
        }
        let is_ours = upgrade::is_ours(answer.upgrade);
        let accept = told.accept.zip(key.accept());
        let is_right = accept.is_some_and(|(text, ours)| ours == *text);
        if answer.is_last || told.is_bad || !is_ours || !is_right {
            return Err(Fault::Upgrade.into());
        }
        input.take(answer.size);
        return Ok(true);
    }
}
