use crate::disk;
use dope_manifold::conn;
use std::rc;

/// a file that nobody sees before it is whole
pub struct Stage {
    disk: disk::Disk,
    dir: rc::Rc<dope::file::File>,
    file: rc::Rc<dope::file::File>,
    name: std::ffi::CString,
    /// what is not on the disk yet
    text: conn::Kept,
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
            text: conn::Kept::new(),
            size: 0,
        }
    }

    pub fn write<'a>(
        &'a mut self,
        bytes: &[u8],
    ) -> impl dope_fiber::Op<Output = sark::Result<()>> + use<'a> {
        use dope_fiber::Turn;
        let kept = Turn::space(|_space, seen| {
            let loan = seen.pass.purse.earn(seen.row, bytes.len() as u32, seen.now);
            self.text.add(loan, bytes);
        });
        self.flush(kept.ok_or(sark::Status::CONFLICT), dope_fiber::file::PAGE)
    }

    #[dope_fiber::fiber]
    async fn flush(&mut self, kept: Result<(), sark::Status>, least: usize) -> sark::Result<()> {
        kept?;
        while self.text.len() >= least {
            let count = self.text.len().min(dope_fiber::file::PAGE);
            let page = &self.text.as_ref()[..count];
            self.disk.write(&self.file, self.size, page).await?;
            self.text.leave(count);
            self.size += count as u64;
        }
        Ok(())
    }

    #[dope_fiber::fiber]
    pub async fn publish(mut self) -> sark::Result<u64> {
        use dope_sys::file;
        self.flush(Ok(()), 1).await?;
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
        return sark::Status::CONFLICT.into();
    }
    fault.into()
}
