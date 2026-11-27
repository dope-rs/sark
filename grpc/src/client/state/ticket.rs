use crate::{
    Status,
    client::{receive, state::calls},
};

pub(in crate::client) trait Ticket<'d>: Copy
{
    fn reserve(ingress: &mut receive::Assembler<'d>) -> Result<(Self, calls::Target), Status>;
}

impl<'d> Ticket<'d> for receive::UnaryKey
{
    fn reserve(ingress: &mut receive::Assembler<'d>) -> Result<(Self, calls::Target), Status> {
        let key = ingress.claim_unary()?;
        Ok((key, calls::Target::Unary(key)))
    }
}

impl<'d> Ticket<'d> for receive::StreamKey
{
    fn reserve(ingress: &mut receive::Assembler<'d>) -> Result<(Self, calls::Target), Status> {
        let key = ingress.claim_stream()?;
        Ok((key, calls::Target::Streaming(key)))
    }
}
