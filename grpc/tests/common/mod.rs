dope_fiber::probe!(dope_fiber);

pub mod codec;
pub mod grpc;
pub mod headers;
pub mod messages;

use dope::core::ring::{Engine, Spec};

type Reported = <Engine as Spec>::Reported;
