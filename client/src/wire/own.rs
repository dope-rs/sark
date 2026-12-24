use dope::timer;
use std::rc;

/// what a pool of connections to one origin holds
pub struct Own {
    pub(crate) origin: rc::Rc<crate::Origin>,
    /// how long a connection may lie idle
    pub idle: timer::Span,
}
