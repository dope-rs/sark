use crate::{cache, files::shelf, load};
use dope::{file, queue, timer};
use dope_fiber::{resource, several, time};
use dope_manifold::{conn, worker};
use dope_sys::{file::watch, ring};
use std::{cell, io, num, os::fd::AsFd as _, rc};

/// a name that is told of, or its path if nobody tells
type Told = Result<sark::files::Place, Box<[u8]>>;
type Lead<'a> = load::Lead<'a, Told, rc::Rc<sark::files::Asset>>;
/// a folder by the way to it; the first one has none
type Home<'a> = Option<file::path::Relative<'a>>;

/// the files below one directory, at hand until one is changed or replaced, or a folder on the way to it
pub struct Folder {
    shelf: cell::RefCell<crate::files::shelf::Shelf>,
    loads: load::Loads<Told, rc::Rc<sark::files::Asset>>,
    seed: cache::Seed,
    /// that nobody tells of a change was said
    is_said: cell::Cell<bool>,
}

impl resource::Resource for Folder {
    type Config<'a> = &'a std::path::Path;
    type Error = io::Error;
    type Store = <dope_fiber::file::Dir as resource::Resource>::Store;
    type Bed<'d> = <dope_fiber::file::Dir as resource::Resource>::Bed<'d>;
    type Part<'d> = <dope_fiber::file::Dir as resource::Resource>::Part<'d>;
    type Door<'d, I> = <dope_fiber::file::Dir as resource::Resource>::Door<'d, I>;
    type Asks<'d, I, const J: usize> =
        <dope_fiber::file::Dir as resource::Resource>::Asks<'d, I, J>;

    fn disk(&self) -> Option<dope_fiber::file::Disk> {
        Some(self.shelf.borrow().dir.disk)
    }

    fn rows(root: &std::path::Path, workers: num::NonZeroUsize) -> Result<u32, resource::Few> {
        <dope_fiber::file::Dir as resource::Resource>::rows(root, workers)
    }

    fn open<'d, P, I>(
        root: &std::path::Path,
        site: resource::Site<'_, 'd, P>,
        store: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> io::Result<resource::Opened<'d, Self, I>> {
        use crate::files::shelf::ROOM;
        let room = site.buy(ROOM as u64) as usize;
        let own =
            <dope_fiber::file::Dir as resource::Resource>::open::<P, I>(root, site, store, bed)?;
        let mut shelf = crate::files::shelf::Shelf::new(root, own.handle, room)?;
        if let Err(why) = shelf.enter()
            && !is_passing(&why)
        {
            let text = format!("Cannot serve {}: {why}.", root.display());
            return Err(io::Error::other(text));
        }
        let handle = Self {
            shelf: shelf.into(),
            loads: load::Loads::default(),
            seed: cache::Seed::default(),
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
    dope_fiber::file::Dir: resource::Mount<'d, N, H, I>,
{
    type Place = <dope_fiber::file::Dir as resource::Mount<'d, N, H, I>>::Place;
    type Kinds = <dope_fiber::file::Dir as resource::Mount<'d, N, H, I>>::Kinds;

    fn mount<K: ring::raw::Kernel>(
        door: Self::Door<'d, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        <dope_fiber::file::Dir as resource::Mount<'d, N, H, I>>::mount(door, place, ring, host)
    }
}

impl<N: sark::files::Named> several::Hits<N> for &Folder {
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
        name: impl sark::files::Named,
    ) -> impl dope_fiber::Op<Output = sark::Result<crate::File>> {
        use dope_fiber::several::Near;
        Near::new(self, name, Self::fetch)
    }

    /// from the disk, by one for all who ask while it is on its way
    #[dope_fiber::fiber]
    async fn fetch(&self, name: impl sark::files::Named) -> sark::Result<crate::File> {
        let path = name.path().ok_or(sark::Status::NOT_FOUND)?;
        let (text, came) = (path.as_bytes(), self.loads.now());
        let home = self.walk(path.split().0).await?;
        let (lead, dir) = loop {
            let now = time::Now.await;
            let (told, dir) = {
                let mut shelf = self.shelf.borrow_mut();
                if let Some(asset) = shelf.find(text, now) {
                    return Ok(crate::File(asset));
                }
                let place = shelf.site.place(text);
                (place.ok_or_else(|| text.into()), shelf.dir.clone())
            };
            use crate::cache::Key;
            match self.loads.join(Key::new(&self.seed, told)) {
                Ok(lead) => break (lead, dir),
                Err((_, load)) => {
                    if let Some(asset) = load.wait(came).await {
                        return Ok(crate::File(asset?));
                    }
                }
            }
        };
        drop(home);
        if lead.key.own.is_err() {
            lead.begin();
        }
        let asset = self.gather(&dir, path, &lead).await;
        if let (Ok(place), Ok(asset)) = (&lead.key.own, &asset)
            && lead.is_told()
            && !asset.is_short()
        {
            let (held, now) = (
                shelf::Held::File(place.clone(), asset.clone()),
                time::Now.await,
            );
            self.shelf.borrow_mut().keep(text, held, now);
        }
        Ok(crate::File(lead.tell(asset)?))
    }

    /// the folder of a name; each one on the way is told of before a name in it is opened, or it is none
    #[dope_fiber::fiber]
    async fn walk(&self, mut home: Home<'_>) -> sark::Result<Option<sark::files::Place>> {
        let mut way = Vec::new();
        let mut last = loop {
            let place = self.shelf.borrow().site.folder(spelled(home));
            if place.is_some() {
                break place;
            }
            way.push(home);
            let Some(name) = home else { break None };
            home = name.split().0;
        };
        while let Some(home) = way.pop() {
            last = self.enter(home).await?;
            if last.is_none() {
                break;
            }
        }
        Ok(last)
    }

    /// one try: of a folder that nobody can tell of nothing is kept
    #[dope_fiber::fiber]
    async fn enter(&self, home: Home<'_>) -> sark::Result<Option<sark::files::Place>> {
        let (path, now) = (spelled(home), time::Now.await);
        let (place, dir) = {
            let mut shelf = self.shelf.borrow_mut();
            shelf.hear(now);
            (shelf.site.place(path), shelf.dir.clone())
        };
        let Some(place) = place else {
            return Ok(None);
        };
        let folder = match home {
            None => dir,
            Some(home) => match dir.within(home).await {
                Ok(folder) => folder,
                Err(dope_fiber::file::Fault::File(
                    dope_sys::file::Open::Missing(_) | dope_sys::file::Open::Kind(_),
                )) => {
                    return Err(sark::Status::NOT_FOUND.into());
                }
                Err(_) => return Ok(None),
            },
        };
        if let Err(why) = place.mark(folder.own.as_fd(), watch::Kind::Dir) {
            self.warn(path, why);
            return Ok(None);
        }
        let held = shelf::Held::Folder(place.clone());
        self.shelf.borrow_mut().keep(path, held, now);
        Ok(Some(place))
    }

    /// once, why files are not kept
    fn warn(&self, path: &[u8], why: watch::Error) {
        if why != watch::Error::Platform && !self.is_said.replace(true) {
            use dope_fiber::Turn;
            Turn::warn(format_args!(
                "/{}: {why}: files whose changes are not reported are read for every request",
                path.escape_ascii()
            ));
        }
    }

    /// the file as it is, and as it lies packed beside it
    #[dope_fiber::fiber]
    async fn gather(
        &self,
        dir: &dope_fiber::file::Dir,
        path: file::path::Relative<'_>,
        lead: &Lead<'_>,
    ) -> sark::Result<rc::Rc<sark::files::Asset>> {
        let plain = self.load(dir, path, b"", lead).await?;
        let (plain, changed) = plain.ok_or(sark::Status::NOT_FOUND)?;
        let mut packed = [None, None];
        for (place, end) in packed.iter_mut().zip(sark::files::Asset::ENDS) {
            let form = self.load(dir, path, end, lead).await?;
            *place = form.map(|(form, _changed)| form);
        }
        Ok(sark::files::Asset::new(path.as_bytes(), changed, plain, packed).into())
    }

    /// an upload, into the folder that stands there now
    #[dope_fiber::fiber]
    pub async fn stage(&self, name: impl sark::files::Named) -> sark::Result<crate::Stage> {
        let path = name.path().ok_or(sark::Status::NOT_FOUND)?;
        let now = time::Now.await;
        let dir = {
            let mut shelf = self.shelf.borrow_mut();
            shelf.hear(now);
            shelf.dir.clone()
        };
        use crate::files::stage::Stage;
        Ok(Stage(dir.fresh(path).await.map_err(missing)?))
    }

    #[dope_fiber::fiber]
    async fn load(
        &self,
        dir: &dope_fiber::file::Dir,
        path: file::path::Relative<'_>,
        end: &'static [u8],
        lead: &Lead<'_>,
    ) -> sark::Result<Option<(sark::files::Form, u64)>> {
        let Some(name) = path.ended(end) else {
            return Ok(None);
        };
        let file = loop {
            let file = if lead.is_told() {
                dir.open(name.lend()).await
            } else {
                dir.follow(name.lend()).await
            };
            match file {
                Ok(file) => break file,
                Err(dope_fiber::file::Fault::File(dope_sys::file::Open::Loop(_)))
                    if lead.is_told() =>
                {
                    lead.begin()
                }
                Err(fault) if is_absent(&fault) => return Ok(None),
                Err(fault) => return Err(fault.into()),
            }
        };
        // what is done to it from here on is heard, so what is read now is what lies there or is not kept
        let told = match &lead.key.own {
            Ok(place) if lead.is_told() => place.mark(file.own.as_fd(), watch::Kind::File),
            _ => Ok(()),
        };
        if let Err(why) = told {
            lead.begin();
            self.warn(path.as_bytes(), why);
        }
        loop {
            use dope_sys::file::Kind;
            use sark::files::Far;
            let facts = file.facts()?;
            if facts.kind != Kind::File {
                return Ok(None);
            }
            let (size, changed) = (facts.size as usize, facts.changed.to_secs().get());
            let room = match facts.size {
                0..=Far::NEAR => self.shelf.borrow_mut().room(size),
                _ => None,
            };
            let Some(mut text) = room else {
                use sark::files::Body;
                let far = Far::new(dir.own.clone(), name, facts.size);
                let (tag, body) = ((&facts).into(), Body::Far(far));
                return Ok(Some((sark::files::Form { tag, body }, changed)));
            };
            let mut at = 0;
            while at != size {
                let bytes = file.read(at as u64, (size - at) as u32).await?;
                if bytes.is_empty() {
                    break;
                }
                text.fill(bytes);
                at += bytes.len();
            }
            if at == size {
                return Ok(Some((text.into(), changed)));
            }
        }
    }
}

/// limits shared with other programs, or a system that never reports changes
const fn is_passing(why: &watch::Error) -> bool {
    matches!(
        why,
        watch::Error::Full(_) | watch::Error::Resource(_) | watch::Error::Platform
    )
}

fn spelled(home: Home<'_>) -> &[u8] {
    home.map_or(b"", |home| home.as_bytes())
}

fn is_absent(fault: &dope_fiber::file::Fault) -> bool {
    use dope_sys::kernel::Error;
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
            | dope_sys::file::Open::Failed(Error::EXDEV)
    )
}

pub(crate) fn missing(fault: dope_fiber::file::Fault) -> sark::Error {
    if is_absent(&fault) {
        sark::Status::NOT_FOUND.into()
    } else {
        fault.into()
    }
}
