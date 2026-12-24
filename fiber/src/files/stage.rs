use crate::disk;
use std::rc;

/// a file that nobody sees before it is whole
pub struct Stage {
    disk: disk::Disk,
    dir: rc::Rc<dope::file::File>,
    file: rc::Rc<dope::file::File>,
    name: std::ffi::CString,
    text: Vec<u8>,
    size: u64,
}

impl Stage {
    pub(super) fn new(
        disk: disk::Disk,
        dir: rc::Rc<dope::file::File>,
        file: dope::file::File,
        name: std::ffi::CString,
    ) -> Self {
        Self {
            disk,
            dir,
            file: file.into(),
            name,
            text: Vec::new(),
            size: 0,
        }
    }

    pub fn write<'a>(
        &'a mut self,
        bytes: &[u8],
    ) -> impl dope_fiber::Op<Output = sark::Result<()>> + use<'a> {
        self.text.extend_from_slice(bytes);
        self.flush(dope_fiber::file::PAGE)
    }

    #[dope_fiber::fiber]
    async fn flush(&mut self, least: usize) -> sark::Result<()> {
        while self.text.len() >= least {
            let count = self.text.len().min(dope_fiber::file::PAGE);
            let page = &self.text[..count];
            self.disk.write(&self.file, self.size, page).await?;
            self.text.drain(..count);
            self.size += count as u64;
        }
        Ok(())
    }

    #[dope_fiber::fiber]
    pub async fn publish(mut self) -> sark::Result<u64> {
        use dope_sys::file;
        self.flush(1).await?;
        self.disk.sync(&self.file, file::Sync::All).await?;
        let linked = self.disk.link(&self.file, &self.dir, self.name);
        if let Err(fault) = linked.await {
            return Err(refused(fault));
        }
        self.disk.sync(&self.dir, file::Sync::All).await?;
        Ok(self.size)
    }
}

fn refused(fault: dope_fiber::file::Fault) -> sark::Error {
    use dope_sys::file::Open;
    if let dope_fiber::file::Fault::File(Open::Exists(_)) = fault {
        use sark::Status;
        return Status::CONFLICT.into();
    }
    fault.into()
}
