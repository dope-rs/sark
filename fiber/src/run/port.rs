use crate::run;
use dope_manifold::io::layer;

pub(crate) struct Port<'d, S: run::Server> {
    pub tls: Option<<S::Tls as layer::Server>::Side<'d>>,
    pub is_two: bool,
}
