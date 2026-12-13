use crate::common;
use crate::common::Probe as _;
use dope::core::executor::session::{OBSERVE, PROPAGATE};
use dope_test::harness::Executor;

use std::{
    cell::Cell, convert::Infallible, fs, net::SocketAddr, num::NonZero, os::unix::fs::symlink,
    path::Path,
};

use dope::{
    core::{
        Errno,
        driver::{route::KeyTag, settings::claim::Needs},
        io::fs::Offset,
    },
    manifold::file::read,
};
use dope_fiber::task::time::clock::Clock;
use dope_test::{
    harness::{scenario, support::file::Directory},
    reclaim, turn,
};
use sark_fiber::files::{self, CHUNK_BYTES, Error, Layout};

use common::{
    route::baseline::Full,
    support::{
        Fixed,
        files::{EMPTY, ORIGINAL, Profile, REPLACEMENT, TRUNCATED},
    },
};

struct Site<'p, 'd> {
    assets: files::Mount<'p, 'd>,
    icons: files::Mount<'p, 'd, true>,
    inner: &'p Path,
    staged: Cell<Option<files::Request<'d>>>,
}

#[sark_fiber::handler]
async fn stage<'p>(request: files::Request, site: &Site<'p, '_>) -> Fixed<'d> {
    assert!(site.staged.replace(Some(request)).is_none());
    Fixed::ok(b"staged")
}

#[sark_fiber::handler]
async fn swap<'p>(request: files::Request, site: &Site<'p, '_>) -> files::Response<'p, 'd, false> {
    let first = site.staged.take().expect("first request");
    let start = Clock::now().await;
    site.icons
        .try_serve::<false>(first)
        .await
        .expect("warm sidecar");
    fs::rename(site.inner.join("next.br"), site.inner.join("live.svg.br"))
        .expect("replace sidecar");
    let response = site
        .icons
        .try_serve::<false>(request)
        .await
        .expect("warm lookup");
    let end = Clock::now().await;
    assert_eq!(start, end);
    response
}

sark_fiber::define_route! {
    Routes<'p>: Site<'p, '_> => {
        FILES "/assets" => assets,
        FILES "/assets/icons" => icons,
        GET "/assets/icons/health" => Full,
        GET "/stage/:file" => request(path, header) async(capacity = 1, body = discarded) stage,
        GET "/swap/:file" => request(path, header) async stream(capacity = 1, body = discarded) swap,
    }
}

fn serve(outer: &Path, inner: &Path, readers: NonZero<u32>, peer: impl FnOnce(SocketAddr)) {
    use common::server::{MAX_CONNECTIONS, Plan};
    use dope::manifold::network::{listener::Watch, wire};
    use o3::base::cell::region::Seed;
    use sark_core::http::field::date;
    use sark_core::life::mode::Disabled;
    use sark_fiber::{Config, Throughput};

    let (pair, plan) = Plan::isolated().expect("listener");
    pair.run(
        |context, listener| {
            let plan = plan.with_bound(listener);
            let bytes = CHUNK_BYTES * 2 * readers.get() as usize;
            let files = Layout::<12>::try_new(readers, bytes).expect("file layout");
            let config = Needs::from_tree(&(&plan, &files))
                .and_then(|needs| needs.resolve::<Throughput>())
                .expect("resources");
            let mut retired = reclaim::Events(Vec::new());
            Executor(context, config)
                .try_run(
                    &mut retired,
                    |core, (domains, file_mem): &mut (_, _), root| {
                        let driver = core.driver();
                        let (http, file) = Profile::grants(root);
                        let (trunk, key) = file.split();
                        let (storage, budget) = files.install(trunk, file_mem).expect("file port");
                        let state = Site {
                            inner,
                            staged: Cell::new(None),
                            assets: files::Directory::new(outer)
                                .install(storage.port(), budget)
                                .expect("assets"),
                            icons: files::Directory::new(inner)
                                .sidecars()
                                .install(storage.port(), budget)
                                .expect("icons"),
                        };
                        let clock = date::Clock::new().expect("date");
                        let (prepared, deadline) = plan
                            .prepare_in(wire::Identity, &clock, driver, http)
                            .expect("listener storage");
                        Seed::scope(&mut (), |seed, ()| {
                            let brand = seed.token();
                            let driver = core.driver();
                            let app = Routes::try_new::<wire::Identity, KeyTag<0>, _, _, _>(
                                brand,
                                &state,
                                Config::new(MAX_CONNECTIONS),
                                Disabled(()),
                                prepared.binding(driver.driver_ref()),
                                deadline,
                                &clock,
                            )
                            .expect("routes");
                            let mut watch = Watch::new();
                            let (effect, wait) = watch.split();
                            let network = prepared
                                .build(app, effect, driver, domains)
                                .expect("network");
                            let (reader, _) =
                                read::Reader::try_new(&storage, driver, key).expect("reader");
                            let server = files::Server::<_, 12> { network, reader };
                            let result = OBSERVE.run(core, server, scenario::TIMEOUT, |app| {
                                app.drive_until((), wait)
                                    .map(|exit| exit.map_continue(|_| ()))
                            });
                            let (drive, shutdown) = watch.finish(result).expect("session");
                            assert!(shutdown.is_none(), "{shutdown:?}");
                            drive.expect("listener");
                        });
                    },
                )
                .expect("driver");
            assert!(retired.0.is_empty());
            Ok::<_, Infallible>(())
        },
        peer,
    )
    .expect("server");
}

#[test]
fn selects_specific_route() {
    use common::server::peer::{Endpoint as _, Response as _};
    use dope::core::{Backend, dope_sys::io::file::native::Dir as _};

    let dir =
        Directory::try_new("file_routes", |result| result.expect("cleanup")).expect("fixture");
    let outer = dir.path();
    let inner = outer.join("theme");
    let long = "a".repeat(253);
    for (root, body) in [(outer.join("icons"), b"outer"), (inner.clone(), b"inner")] {
        fs::create_dir_all(root.join("tiny")).expect("nested directory");
        fs::write(root.join("tiny/mark.svg"), body).expect("asset");
        fs::write(root.join("health"), b"file").expect("shadowed asset");
    }
    fs::write(inner.join(&long), b"wide").expect("identity asset");
    fs::write(inner.join("tiny/fallback.svg.gz"), b"gzip").expect("gzip sidecar");
    let live = inner.join("live.svg");
    let original = &ORIGINAL[..CHUNK_BYTES + 1];
    fs::write(&live, original).expect("live asset");
    serve(outer, &inner, NonZero::<u32>::MIN, |address| {
        let explicit = address.try_get("/assets/icons/health").expect("explicit");
        assert!(explicit.ends_with(b"\r\n\r\nok"));
        let get = format!("GET /assets/icons/{long} HTTP/1.1\r\n");
        let both = b"Host: files\r\nAccept-Encoding: br, gzip\r\nConnection: close\r\n\r\n";
        for (path, headers, body) in [
            (
                b"GET /assets/icons/tiny/m%61rk.svg?version=1 HTTP/1.1\r\n".as_slice(),
                both.as_slice(),
                b"\r\n\r\ninner".as_slice(),
            ),
            (
                b"GET /assets/icons/tiny/f%61llback.svg HTTP/1.1\r\n",
                b"Host: files\r\nAccept-Encoding: br, gzip;q=0.9, identity;q=0.8\r\nConnection: close\r\n\r\n",
                b"\r\n\r\ngzip",
            ),
            (get.as_bytes(), both, b"\r\n\r\nwide"),
        ] {
            let response = address.try_request(&[path, headers]).expect("asset");
            assert!(response.ends_with(body));
        }
        for (encoding, status) in [
            ("br, identity;q=0", "HTTP/1.1 406 Not Acceptable"),
            ("br, identity;q=0.5", "HTTP/1.1 404 Not Found"),
        ] {
            let missing = address
                .try_request(&[
                    b"GET /assets/icons/tiny/f%61llback.svg HTTP/1.1\r\nHost: files\r\nAccept-Encoding: ",
                    encoding.as_bytes(),
                    b"\r\nConnection: close\r\n\r\n",
                ])
                .expect("missing representation");
            assert_eq!(missing.status_line(), status.as_bytes());
        }
        let get_live = |prefix: &[u8]| {
            address
                .try_request(&[
                    b"GET /",
                    prefix,
                    b"/live.svg HTTP/1.1\r\nHost: files\r\nAccept-Encoding: br, identity;q=0.5\r\nConnection: close\r\n\r\n",
                ])
                .expect("live asset")
        };
        let icons = b"assets/icons";
        for _ in 0..2 {
            assert!(get_live(icons).ends_with(original));
        }
        let updated = inner.join("next.svg");
        fs::write(&updated, b"replacement").expect("new bytes");
        fs::rename(updated, &live).expect("replace asset");
        assert!(get_live(icons).ends_with(b"\r\n\r\nreplacement"));
        let sidecar = inner.join("live.svg.br");
        fs::write(&sidecar, b"brotli").expect("new sidecar");
        assert!(get_live(icons).ends_with(b"\r\n\r\nbrotli"));
        if Backend::WATCH_CHANGES {
            fs::write(inner.join("next.br"), b"changed").expect("next sidecar");
            assert!(get_live(b"stage").ends_with(b"\r\n\r\nstaged"));
            let body = get_live(b"swap");
            assert!(body.ends_with(b"\r\n\r\nbrotli") || body.ends_with(b"\r\n\r\nchanged"));
            assert!(get_live(icons).ends_with(b"\r\n\r\nchanged"));
        }
        fs::remove_file(sidecar).expect("remove sidecar");
        assert!(get_live(icons).ends_with(b"\r\n\r\nreplacement"));
    });
}

#[test]
fn serves_miss_bursts() {
    use std::{
        io::{Read as _, Write as _},
        net::TcpStream,
    };

    const BURST: u32 = 4;
    let dir = Directory::try_new("file_cache", |result| result.expect("cleanup")).expect("fixture");
    let outer = dir.path();
    let inner = outer.join("theme");
    fs::create_dir_all(&inner).expect("mount directory");
    let live = inner.join("live.svg");
    let original = &ORIGINAL[..CHUNK_BYTES + 1];
    fs::write(&live, original).expect("live asset");
    serve(
        outer,
        &inner,
        NonZero::new(BURST).expect("readers"),
        |address| {
            let request =
                b"GET /assets/icons/live.svg HTTP/1.1\r\nHost: files\r\nConnection: close\r\n\r\n";
            let mut response = Vec::new();
            for (index, body) in [original, b"\r\n\r\nreplacement"].into_iter().enumerate() {
                if index == 1 {
                    let updated = inner.join("next.svg");
                    fs::write(&updated, b"replacement").expect("new bytes");
                    fs::rename(updated, &live).expect("replace asset");
                }
                for _ in 0..2 {
                    let streams = [(); BURST as usize].map(|()| {
                        let mut stream = TcpStream::connect(address).expect("connect");
                        stream.write_all(request).expect("request");
                        stream
                    });
                    for mut stream in streams {
                        response.clear();
                        stream.read_to_end(&mut response).expect("response");
                        assert!(response.starts_with(b"HTTP/1.1 200 "));
                        assert!(response.ends_with(body));
                    }
                }
            }
        },
    );
}

#[test]
fn confines_file_reads() {
    let dir = Directory::try_new("arena_files", |result| result.expect("remove files"))
        .expect("fixture directory");
    let path = dir.path().join("site.css");
    fs::write(&path, ORIGINAL).expect("original file");
    fs::write(dir.path().join("empty"), EMPTY).expect("empty file");
    fs::create_dir(dir.path().join("nested")).expect("nested directory");
    symlink("site.css", dir.path().join("link")).expect("symlink");
    let layout = Layout::<12>::try_new(NonZero::<u32>::MIN, 32 * 1024).expect("read layout");
    let config = Needs::from_tree(&layout)
        .expect("file claims")
        .resolve::<Profile>()
        .expect("driver settings");
    let mut retired = reclaim::Events(Vec::new());
    Executor((), config)
        .try_run(&mut retired, |core, domains, seed| {
            let driver = core.driver();
            let (trunk, key) = Profile::grants(seed).1.split();
            let (storage, budget) = layout.install(trunk, domains).expect("file resources");
            let (reader, _) =
                read::Reader::<KeyTag<12>>::try_new(&storage, driver, key).expect("file reader");
            let root = files::Directory::new(dir.path())
                .install(storage.port(), budget)
                .expect("file root");
            PROPAGATE
                .run(core, reader, scenario::TIMEOUT, |app| {
                    let open = |app: &mut _, name: &[u8]| {
                        turn::TEST
                            .try_run(app, root.open(name)?)
                            .expect("file progress")
                    };
                    assert!(matches!(root.open(b"../site.css"), Err(Error::Path(_))));
                    for (name, expected) in [
                        (b"missing".as_slice(), Errno::NOT_FOUND),
                        (b"link".as_slice(), Errno::SYMLINK_LOOP),
                    ] {
                        let result = open(app, name);
                        assert!(matches!(
                            result,
                            Err(Error::Open(read::Error::System(cause)))
                                if cause == expected
                        ));
                    }
                    let result = open(app, b"nested");
                    assert!(matches!(result, Err(Error::Kind(_))));
                    let body = open(app, b"site.css").expect("regular file");
                    Profile::check(app, body, Ok(ORIGINAL)).expect("body progress");
                    assert_eq!(budget.stream.resident(), 0);
                    fs::write(dir.path().join("replacement"), REPLACEMENT).expect("replacement");
                    fs::rename(dir.path().join("replacement"), &path).expect("replace file");
                    let one = Offset::fixed::<1>();
                    let three = Offset::fixed::<3>();
                    for (before, after, error) in [
                        (
                            REPLACEMENT,
                            TRUNCATED,
                            Error::Truncated {
                                expected: three,
                                observed: one,
                            },
                        ),
                        (
                            TRUNCATED,
                            REPLACEMENT,
                            Error::Changed {
                                expected: one,
                                observed: three,
                            },
                        ),
                    ] {
                        let body = open(app, b"site.css").expect("updated file");
                        Profile::check(app, body, Ok(before)).expect("body progress");
                        let body = open(app, b"site.css").expect("before resize");
                        fs::write(&path, after).expect("resize file");
                        Profile::check(app, body, Err(error)).expect("body progress");
                    }
                    let body = open(app, b"empty").expect("empty file");
                    assert!(body.is_none());
                    assert_eq!(budget.stream.resident(), 0);
                })
                .expect("file shutdown");
        })
        .expect("native lifecycle");
    assert!(
        retired.0.is_empty(),
        "unexpected reclamation: {:?}",
        retired.0
    );
}
