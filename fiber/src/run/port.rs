pub(crate) struct Port<'d> {
    pub tls: Option<dope_tls::Server<'d>>,
    pub is_two: bool,
}
