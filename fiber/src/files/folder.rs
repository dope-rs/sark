use crate::{cache, disk, load};
use dope::{file, queue, timer};
use dope_fiber::{resource, several, time};
use dope_manifold::{conn, worker};
use dope_sys::{file::watch, kernel, ring};
use sark::files;
use std::{cell, hash, io, num, rc};

type Path = rc::Rc<[u8]>;
/// who tells of a file, or its name if nobody does
type Told = Result<files::Due, Path>;
type Lead<'a> = load::Lead<'a, Told, rc::Rc<files::Asset>>;

/// the files below one directory, at hand until one is replaced or written to by its name, or a folder above it
pub struct Folder {
    disk: disk::Disk,
    shelf: cell::RefCell<files::Shelf>,
    seed: hash::RandomState,
    homes: load::Loads<files::Due, ()>,
    assets: load::Loads<Told, rc::Rc<files::Asset>>,
    /// that the kernel tells of no more folders was said
    is_said: cell::Cell<bool>,
}

impl resource::Resource for Folder {
    type Config<'a> = &'a std::path::Path;
    type Error = io::Error;
    type Store = <disk::Disk as resource::Resource>::Store;
    type Bed<'d> = <disk::Disk as resource::Resource>::Bed<'d>;
    type Part<'d> = <disk::Disk as resource::Resource>::Part<'d>;
    type Door<'d, I> = <disk::Disk as resource::Resource>::Door<'d, I>;
    type Asks<'d, I, const J: usize> = <disk::Disk as resource::Resource>::Asks<'d, I, J>;

    fn disk(&self) -> Option<disk::Disk> {
        Some(self.disk)
    }

    fn rows(_: &std::path::Path, workers: num::NonZeroUsize) -> Result<u32, resource::Few> {
        <disk::Disk as resource::Resource>::rows((), workers)
    }

    fn open<'d, P, I>(
        root: &std::path::Path,
        site: resource::Site<'_, 'd, P>,
        store: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> io::Result<resource::Opened<'d, Self, I>> {
        let room = site.buy(files::Shelf::ROOM as u64) as usize;
        let mut shelf = files::Shelf::open(root, room).map_err(|cause| {
            let text = format!("Cannot open {} ({cause}).", root.display());
            io::Error::new(cause.kind(), text)
        })?;
        if let Some(due) = shelf.due(b"")
            && let Err(why) = shelf.enter(&due, &due.root)
            && !is_passing(&why)
        {
            let text = format!("Cannot serve {}: {why}.", root.display());
            return Err(io::Error::other(text));
        }
        let own = <disk::Disk as resource::Resource>::open::<P, I>((), site, store, bed)
            .map_err(io::Error::other)?;
        let handle = Self {
            disk: own.handle,
            shelf: shelf.into(),
            seed: hash::RandomState::new(),
            homes: load::Loads::default(),
            assets: load::Loads::default(),
            is_said: cell::Cell::default(),
        };
        Ok(resource::Opened {
            handle,
            part: own.part,
            door: own.door,
        })
    }
}

impl<'d, N, H, I> resource::Mount<'d, N, H, I> for Folder
where
    N: worker::Nat,
    disk::Disk: resource::Mount<'d, N, H, I>,
{
    type Place = <disk::Disk as resource::Mount<'d, N, H, I>>::Place;
    type Kinds = <disk::Disk as resource::Mount<'d, N, H, I>>::Kinds;

    fn mount<K: ring::raw::Kernel>(
        door: Self::Door<'d, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        <disk::Disk as resource::Mount<'d, N, H, I>>::mount(door, place, ring, host)
    }
}

impl<N: files::Named> several::Hits<N> for &Folder {
    type Out = sark::Result<crate::File>;

    fn hit(self, name: &N, now: timer::Tick) -> Option<Self::Out> {
        let asset = self.shelf.borrow_mut().find(name.text(), now)?;
        Some(Ok(crate::File(asset)))
    }
}

impl Folder {
    /// a file of the folder; one that was asked for and has not changed is at hand
    pub fn open(
        &self,
        name: impl files::Named,
    ) -> impl dope_fiber::Op<Output = sark::Result<crate::File>> {
        use dope_fiber::several::Near;
        Near::new(self, name, Self::fetch)
    }

    /// from the disk, by one for all who ask while it is on its way
    #[dope_fiber::fiber]
    async fn fetch(&self, name: impl files::Named) -> sark::Result<crate::File> {
        let path = name.path().ok_or(sark::Status::NOT_FOUND)?;
        let (text, came) = (path.as_bytes(), self.assets.now());
        self.walk(path.split().0).await?;
        let (lead, now) = loop {
            let now = time::Now.await;
            let told = {
                let mut shelf = self.shelf.borrow_mut();
                if let Some(asset) = shelf.find(text, now) {
                    return Ok(crate::File(asset));
                }
                shelf.due(text).ok_or_else(|| text.into())
            };
            match self.assets.join(cache::Key::new(&self.seed, told)) {
                Ok(lead) => break (lead, now),
                Err((_, load)) => {
                    if let Some(asset) = load.wait(came).await {
                        return Ok(crate::File(asset?));
                    }
                }
            }
        };
        let root = match &lead.key.own {
            Ok(due) => due.root.clone(),
            Err(_) => {
                lead.begin();
                self.shelf.borrow_mut().root(now)
            }
        };
        let asset = self.gather(&root, path, &lead).await;
        if let (Ok(due), Ok(asset)) = (&lead.key.own, &asset)
            && lead.is_told()
        {
            self.shelf.borrow_mut().keep(due, asset);
        }
        Ok(crate::File(lead.tell(asset)?))
    }

    /// every folder on the way is told of before a name in it is opened
    #[dope_fiber::fiber]
    async fn walk(&self, mut home: Option<file::path::Relative<'_>>) -> sark::Result<()> {
        let mut way = Vec::new();
        while !self.shelf.borrow().is_dir(spelled(home)) {
            way.push(home);
            let Some(name) = home else { break };
            home = name.split().0;
        }
        while let Some(home) = way.pop() {
            self.enter(home).await?;
        }
        Ok(())
    }

    /// one try: a folder of which nobody can tell is passed by, and what lies in it is not kept
    #[dope_fiber::fiber]
    async fn enter(&self, home: Option<file::path::Relative<'_>>) -> sark::Result<()> {
        let Some(due) = self.shelf.borrow().due(spelled(home)) else {
            return Ok(());
        };
        let lead = match self.homes.join(cache::Key::new(&self.seed, due)) {
            Ok(lead) => lead,
            Err((_, load)) => return load.wait(0).await.unwrap_or(Ok(())),
        };
        let due = &lead.key.own;
        let dir = match home {
            None => Ok(due.root.clone()),
            Some(home) => {
                let how = dope::file::How::DIR.beneath();
                let dir = self.disk.open(&due.root, home, how).await;
                dir.map(rc::Rc::new)
            }
        };
        let done = match dir {
            Ok(dir) => {
                let done = self.shelf.borrow_mut().enter(due, &dir);
                if let Err(why) = done {
                    self.warn(spelled(home), why).await;
                }
                Ok(())
            }
            Err(dope_fiber::file::Fault::File(
                dope_sys::file::Open::Missing(_) | dope_sys::file::Open::Kind(_),
            )) => Err(sark::Status::NOT_FOUND.into()),
            Err(_) => Ok(()),
        };
        lead.tell(done)
    }

    /// once, why files are not kept
    #[dope_fiber::fiber]
    async fn warn(&self, home: &[u8], why: watch::Error) {
        if why != watch::Error::Platform && !self.is_said.replace(true) {
            let line = format!(
                "/{}: {why}: files whose changes are not reported are read for every request",
                home.escape_ascii()
            );
            let _ = self.disk.warn(line).await;
        }
    }

    /// the file as it is, and as it lies packed beside it
    #[dope_fiber::fiber]
    async fn gather(
        &self,
        root: &rc::Rc<dope::file::File>,
        path: file::path::Relative<'_>,
        lead: &Lead<'_>,
    ) -> sark::Result<rc::Rc<files::Asset>> {
        let plain = self.load(root, path, b"", lead).await?;
        let (plain, changed) = plain.ok_or(sark::Status::NOT_FOUND)?;
        let mut packed = [None, None];
        for (place, end) in packed.iter_mut().zip(files::Asset::ENDS) {
            let form = self.load(root, path, end, lead).await?;
            *place = form.map(|(form, _changed)| form);
        }
        Ok(files::Asset::new(path.as_bytes(), changed, plain, packed).into())
    }

    /// an upload, into the folder that stands there now
    #[dope_fiber::fiber]
    pub async fn stage(&self, name: impl files::Named) -> sark::Result<crate::Stage> {
        let (home, name) = name.path().ok_or(sark::Status::NOT_FOUND)?.split();
        let now = time::Now.await;
        let root = self.shelf.borrow_mut().root(now);
        let dir = match home {
            None => root,
            Some(home) => {
                let how = dope::file::How::DIR.beneath();
                let dir = self.disk.open(&root, home, how).await;
                dir.map_err(missing)?.into()
            }
        };
        let file = self.disk.stage(&dir, 0o666).await?;
        Ok(crate::Stage::new(self.disk, dir, file, name.into()))
    }

    #[dope_fiber::fiber]
    async fn load(
        &self,
        root: &rc::Rc<dope::file::File>,
        path: file::path::Relative<'_>,
        end: &'static [u8],
        lead: &Lead<'_>,
    ) -> sark::Result<Option<(files::Form, u64)>> {
        let file = loop {
            let Some(name) = path.ended(end) else {
                return Ok(None);
            };
            let how = dope::file::How::READ;
            let how = if lead.is_told() {
                how.beneath()
            } else {
                how.within()
            };
            match self.disk.open(root, name, how).await {
                Ok(file) => break rc::Rc::new(file),
                Err(dope_fiber::file::Fault::File(dope_sys::file::Open::Loop(_)))
                    if lead.is_told() =>
                {
                    lead.begin()
                }
                Err(dope_fiber::file::Fault::File(dope_sys::file::Open::Failed(
                    kernel::Error::EAGAIN,
                ))) => {}
                Err(fault) if is_absent(&fault) => return Ok(None),
                Err(fault) => return Err(fault.into()),
            }
        };
        use sark::files::Facts;
        while let Some(facts) = Facts::of(&file)? {
            let size = facts.size as usize;
            let room = match facts.is_near() {
                true => self.shelf.borrow_mut().room(size),
                false => None,
            };
            let Some(mut text) = room else {
                let Some(name) = path.ended(end) else {
                    return Ok(None);
                };
                let how = dope::file::How::READ.within();
                use sark::files::{Body, Far};
                let body = Body::Far(Far::new(root.clone(), name, how, facts.size));
                let tag = facts.tag();
                return Ok(Some((files::Form { tag, body }, facts.changed)));
            };
            let mut at = 0;
            while at != size {
                let most = (size - at) as u32;
                let bytes = self.disk.read(&file, at as u64, most).await?;
                if bytes.is_empty() {
                    break;
                }
                text.fill(bytes);
                at += bytes.len();
            }
            if at == size {
                return Ok(Some((text.into(), facts.changed)));
            }
        }
        Ok(None)
    }
}

/// limits shared with other programs, or a system that never reports changes
const fn is_passing(why: &watch::Error) -> bool {
    matches!(
        why,
        watch::Error::Full(_) | watch::Error::Resource(_) | watch::Error::Platform
    )
}

/// the first folder has no name
fn spelled(home: Option<file::path::Relative<'_>>) -> &[u8] {
    home.map_or(b"", |home| home.as_bytes())
}

fn is_absent(fault: &dope_fiber::file::Fault) -> bool {
    let dope_fiber::file::Fault::File(cause) = fault else {
        return false;
    };
    matches!(
        cause,
        dope_sys::file::Open::Missing(_)
            | dope_sys::file::Open::Kind(_)
            | dope_sys::file::Open::Loop(_)
            | dope_sys::file::Open::Long(_)
            | dope_sys::file::Open::Denied(_)
            | dope_sys::file::Open::Failed(kernel::Error::EXDEV)
    )
}

pub(crate) fn missing(fault: dope_fiber::file::Fault) -> sark::Error {
    if is_absent(&fault) {
        sark::Status::NOT_FOUND.into()
    } else {
        fault.into()
    }
}
