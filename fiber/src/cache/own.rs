use dope::timer;
use dope_fiber::resource::store;

/// a cache of one worker alone
pub struct Own;

impl<K> store::Behind<K> for Own {
    type Keys = ();
    type Mark = ();

    fn is_heard((): &()) -> bool {
        true
    }

    fn news((): &()) -> Option<store::News<K>> {
        None
    }

    #[dope_fiber::fiber]
    async fn read((): &(), _: &K) -> store::Read<()> {
        store::Read::Vacant(())
    }

    #[dope_fiber::fiber]
    async fn fill((): &(), (): (), _: &[u8], _: timer::Span) {}
}
