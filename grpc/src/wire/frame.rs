/// what stands in front of a message: is it packed, and how long it is
pub(crate) struct Frame {
    pub(crate) size: usize,
    unpack: Option<u32>,
}

impl Frame {
    /// a longer message is put together beside the window
    pub(crate) const NEAR: usize = 64 << 10;

    pub(crate) const fn head(size: u32) -> [u8; crate::Call::HEAD] {
        let [a, b, c, d] = size.to_be_bytes();
        [0, a, b, c, d]
    }

    pub(crate) fn read(
        &[flag, a, b, c, d]: &[u8; crate::Call::HEAD],
        call: &crate::Call,
    ) -> Result<Self, crate::Status> {
        use sark::press::Fault;
        let size = u32::from_be_bytes([a, b, c, d]) as usize;
        if size > call.limit {
            return Err(crate::Status::large());
        }
        let unpack = match flag {
            0 => None,
            1 if !call.gzip => return Err(crate::Status::internal("missing compression")),
            1 if size == 0 => return Err(Fault::Broken.into()),
            1 => Some(call.limit.min(u32::MAX as usize) as u32),
            _ => return Err(crate::Status::internal("invalid compression flag")),
        };
        Ok(Self { size, unpack })
    }

    pub(crate) fn decode<T, R: crate::Reader<T>>(self, body: &[u8]) -> Result<T, crate::Status> {
        let plain;
        let bytes = match self.unpack {
            Some(limit) => {
                use sark::press::Press;
                plain = Press::unpack(body, limit)?;
                &plain[..]
            }
            None => body,
        };
        Ok(R::read(bytes)?)
    }
}
