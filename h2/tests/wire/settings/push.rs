use crate::common::protocol::Session;
use crate::common::protocol::conn::Controls;
use sark_core::http::field::metadata::block::Response;
use sark_h2::{
    conn::{Error, config::Push, event::Event, machine::Connection},
    frame::{Ack, numbers::SettingId},
};

#[test]
fn accepts_only_zero() {
    for value in [0, 1, 2] {
        let mut conn = Connection::<Response>::try_new().expect("client fixture");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::PrefaceComplete)
        ));
        conn.consume(usize::MAX);
        let settings = Controls::new(Ack::Required)
            .try_settings(&[(SettingId::EnablePush as u16, value)])
            .expect("settings fixture");
        let result = conn.ingress().ingest(&settings);
        if value == 0 {
            let _ = result.expect("server may disable push");
            assert!(conn.state().peer().enable_push == Push::Disabled);
            assert_eq!(
                conn.protocol().output().0,
                Controls::new(Ack::Complete)
                    .try_settings(&[])
                    .expect("settings ACK fixture")
            );
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("decode input"),
                Some(Event::SettingsApplied)
            ));
        } else {
            assert!(matches!(
                result,
                Err(Error::Setting {
                    id: SettingId::EnablePush,
                    value: actual,
                }) if actual == value
            ));
            assert!(conn.protocol().output().0.is_empty());
            assert!(conn.next_event().is_none());
        }
    }
}
