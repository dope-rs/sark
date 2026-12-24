use dope_fiber::file;

/// who reads the files of a worker
pub(crate) type Disk = file::Files<{ file::JOBS }, { file::PAGE }>;
pub(crate) type Copying = file::Copying<{ file::JOBS }, { file::PAGE }>;
