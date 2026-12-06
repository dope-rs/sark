use dope::core::executor::{
    Build as _,
    session::{OBSERVE, PROPAGATE},
};
pub mod common;

use std::{convert::Infallible, fs, num::NonZero, os::unix::fs::symlink};

use dope::{
    core::{
        Errno,
        driver::{route::KeyTag, settings::claim::Needs},
        io::fs::Offset,
    },
    manifold::file::read,
};
use dope_test::{
    fibers,
    harness::{scenario, support::file::Directory},
    reclaim,
};
use sark_fiber::files::{self, CHUNK_BYTES, Error, Layout};

use common::{
    route::baseline::Full,
    support::files::{EMPTY, ORIGINAL, Profile, REPLACEMENT, TRUNCATED},
};

struct Site<'p, 'd> {
    assets: files::Mount<'p, 'd>,
    icons: files::Mount<'p, 'd, true>,
}

sark_fiber::define_route! {
    Routes<'p>: Site<'p, '_> => {
        FILES "/assets" => assets,
        FILES "/assets/icons" => icons,
        GET "/assets/icons/health" => Full,
    }
}

#[test]
fn selects_specific_route() {
    use common::server::{MAX_CONNECTIONS, Plan, peer::Endpoint as _};
    use dope::manifold::network::{listener::Watch, wire};
    use o3::base::cell::region::Token;
    use sark_core::life::mode::Disabled;
    use sark_fiber::{Config, Throughput};
    use sark_http::field::date;

    let dir =
        Directory::try_new("file_routes", |result| result.expect("cleanup")).expect("fixture");
    let outer = dir.path();
    let inner = outer.join("theme");
    for (root, body) in [(outer.join("icons"), b"outer"), (inner.clone(), b"inner")] {
        fs::create_dir_all(root.join("tiny")).expect("nested directory");
        fs::write(root.join("tiny/mark.svg"), body).expect("asset");
        fs::write(root.join("health"), b"file").expect("shadowed asset");
    }
    let (pair, plan) = Plan::isolated().expect("listener");
    pair.run(
        |context, listener| {
            let plan = plan.with_bound(listener);
            let files =
                Layout::<12>::try_new(NonZero::<u32>::MIN, CHUNK_BYTES * 2).expect("file layout");
            let config = Needs::from_tree(&(&plan, &files))
                .and_then(|needs| needs.resolve::<Throughput>())
                .expect("resources");
            let mut retired = reclaim::Events(Vec::new());
            context.run(
                config,
                (),
                (),
                &mut retired,
                |(), _, core| {
                    let driver = core.driver();
                    let (port, budget) = files.install(driver).expect("file port");
                    let state = Site {
                        assets: files::Directory::new(outer)
                            .install(&port, budget)
                            .expect("assets"),
                        icons: files::Directory::new(inner)
                            .sidecars()
                            .install(&port, budget)
                            .expect("icons"),
                    };
                    let clock = date::Clock::new().expect("date");
                    let (prepared, deadline) = plan
                        .prepare_in(wire::Identity, &clock, driver)
                        .expect("listener storage");
                    Token::scope(|brand| {
                        let driver = core.driver();
                        let app = Routes::try_new::<wire::Identity, KeyTag<0>, _, _>(
                            brand,
                            &state,
                            Config::new(MAX_CONNECTIONS),
                            Disabled,
                            prepared.binding(driver.driver_ref()),
                            deadline,
                            &clock,
                        )
                        .expect("routes");
                        let mut watch = Watch::new();
                        let (effect, wait) = watch.split();
                        let network = prepared.build(app, effect, driver).expect("network");
                        let reader = read::Reader::try_new(&port, driver).expect("reader");
                        let server = files::Server::<_, 12> { network, reader };
                        let result = OBSERVE.run_for(core, server, scenario::TIMEOUT, |app| {
                            app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                        });
                        let (drive, shutdown) = watch.finish(result).expect("session");
                        assert!(shutdown.is_none(), "{shutdown:?}");
                        drive.expect("listener");
                    });
                },
                |result| result.expect("driver"),
            );
            assert!(retired.0.is_empty());
            Ok::<_, Infallible>(())
        },
        |address| {
            let explicit = address.try_get("/assets/icons/health").expect("explicit");
            assert!(explicit.ends_with(b"\r\n\r\nok"));
            let nested = address
                .try_request(&[
                    b"GET /assets/icons/tiny/m%61rk.svg?version=1 HTTP/1.1\r\n",
                    b"Host: files\r\nAccept-Encoding: br, gzip\r\nConnection: close\r\n\r\n",
                ])
                .expect("mount");
            assert!(nested.ends_with(b"\r\n\r\ninner"));
        },
    )
    .expect("server");
}

#[test]
fn confines_file_reads() {
    let dir = Directory::try_new("arena_files", |result| result.expect("remove files"))
        .expect("fixture directory");
    let path = dir.path().join("site.css");
    fs::write(&path, ORIGINAL).expect("original file");
    fs::write(dir.path().join("empty"), EMPTY).expect("empty file");
    fs::create_dir(dir.path().join("nested")).expect("nested directory");
    symlink(&path, dir.path().join("link")).expect("symlink");
    let layout = Layout::<12>::try_new(NonZero::<u32>::MIN, CHUNK_BYTES * 2).expect("read layout");
    let config = Needs::from_tree(&layout)
        .expect("file claims")
        .resolve::<Profile>()
        .expect("driver settings");
    {
        let mut retired = reclaim::Events(Vec::new());
        ().run(
            config,
            (),
            (),
            &mut retired,
            |(), _, core| {
                let driver = core.driver();
                let (port, budget) = layout.install(driver).expect("file resources");
                let reader =
                    read::Reader::<KeyTag<12>>::try_new(&port, driver).expect("file reader");
                let root = files::Directory::new(dir.path())
                    .install(&port, budget)
                    .expect("file root");
                PROPAGATE
                    .run_for(core, reader, scenario::TIMEOUT, |app| {
                        let open = |app: &mut _, name: &[u8]| {
                            fibers::TEST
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
                        assert_eq!(
                            Profile::collect(app, body)
                                .expect("body progress")
                                .expect("file bytes"),
                            ORIGINAL
                        );
                        assert_eq!(budget.resident(), 0);
                        fs::write(dir.path().join("replacement"), REPLACEMENT)
                            .expect("replacement");
                        fs::rename(dir.path().join("replacement"), &path).expect("replace file");
                        let body = open(app, b"site.css").expect("replacement file");
                        assert_eq!(
                            Profile::collect(app, body)
                                .expect("body progress")
                                .expect("replacement bytes"),
                            REPLACEMENT
                        );
                        let body = open(app, b"site.css").expect("file before truncation");
                        fs::write(&path, TRUNCATED).expect("truncate file");
                        assert_eq!(
                            Profile::collect(app, body).expect("body progress"),
                            Err(Error::Truncated {
                                expected: Offset::fixed::<3>(),
                                observed: Offset::fixed::<1>(),
                            })
                        );
                        let body = open(app, b"site.css").expect("file before growth");
                        fs::write(&path, REPLACEMENT).expect("grow file");
                        assert_eq!(
                            Profile::collect(app, body).expect("body progress"),
                            Err(Error::Changed {
                                expected: Offset::fixed::<1>(),
                                observed: Offset::fixed::<3>(),
                            })
                        );
                        let body = open(app, b"empty").expect("empty file");
                        assert!(body.is_none());
                        assert_eq!(budget.resident(), 0);
                    })
                    .expect("file shutdown");
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            retired.0.is_empty(),
            "unexpected reclamation: {:?}",
            retired.0
        );
    };
}
