use dope_test::http;
use dope_tls::rustls;
use sark::request;
use sark_fiber::run;
use std::{
    cell, fs,
    io::{self, BufRead as _},
    net, num, path, process, time,
};

const WAIT: time::Duration = time::Duration::from_secs(5);

#[derive(clap::Parser)]
#[command(ignore_errors = true)]
struct Inputs {
    #[arg(long)]
    bind: Option<net::SocketAddr>,
    #[arg(long)]
    listen: Vec<sark::Listener>,
    #[arg(long)]
    ready: Option<path::PathBuf>,
    #[arg(long)]
    workers: Option<num::NonZeroUsize>,
    #[arg(long, default_value = "none")]
    cert: path::PathBuf,
    #[arg(long, default_value = "none")]
    key: path::PathBuf,
    /// a file that the state of `Keeper` wants
    #[arg(long)]
    data: Option<path::PathBuf>,
    #[arg(long, default_value = ".")]
    root: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, h1 = inputs.bind.expect("bind"),
         workers = 1, peers = 3, ready = "counter")]
#[http(body = 1024)]
struct Counter {
    #[state(value = cell::Cell::new(0))]
    visits: cell::Cell<u64>,
}

impl Drop for Counter {
    fn drop(&mut self) {
        eprintln!("{} at the end", self.visits.get());
    }
}

#[sark::routes]
impl Counter {
    #[get("/")]
    fn count(&self) -> u64 {
        use sark_fiber::log::info;
        let visits = self.visits.get() + 1;
        self.visits.set(visits);
        info!("visit {visits}");
        visits
    }
}

#[derive(sark::Server)]
#[server(inputs = Inputs, listen = inputs.listen, workers = inputs.workers, ready = inputs.ready,
         tls = dope_tls::Rustls, cert = inputs.cert, key = inputs.key)]
#[http(coding = sark::Coding::Plain)]
struct Local;

#[sark::routes]
impl Local {
    #[get("/")]
    const TEXT: &str = "x";

    #[get("/worker")]
    fn worker() -> String {
        use std::thread::current;
        format!("{:?}", current().id())
    }

    #[post("/size")]
    fn size(body: request::Body<'_>) -> usize {
        body.len()
    }
}

#[derive(sark::Server)]
#[server(inputs = Inputs, listen = inputs.listen, workers = 1)]
struct Keeper {
    #[state(value = inputs.data.as_ref().map(fs::metadata).transpose()?)]
    _facts: Option<fs::Metadata>,
    #[resource(from = inputs.root)]
    _site: sark_fiber::Folder,
}

#[sark::routes]
impl Keeper {
    #[get("/")]
    const TEXT: &str = "x";
}

fn ready(cmd: &mut process::Command, marker: &path::Path) -> process::Child {
    use std::fs::remove_file;
    let mut child = cmd.spawn().expect("child");
    let start = time::Instant::now();
    while !marker.exists() {
        use std::thread::sleep;
        assert!(start.elapsed() < WAIT && child.try_wait().expect("wait").is_none());
        sleep(time::Duration::from_millis(5));
    }
    remove_file(marker).expect("marker");
    child
}

/// this program; `under` is a tool that sets a limit and then runs it
fn command(under: &[&str]) -> io::Result<process::Command> {
    use std::{env::current_exe, process::Stdio};
    let own = current_exe()?;
    let mut command = match under {
        [] => process::Command::new(own),
        [tool, limit @ ..] => {
            let mut command = process::Command::new(tool);
            command.args(limit).arg(own);
            command
        }
    };
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    Ok(command)
}

const ANY: &str = "--listen=http://127.0.0.1:0";

/// a start that fails, and the sentence that it ends with
struct Row {
    command: process::Command,
    why: String,
}

impl Row {
    fn new(under: &[&str], args: &[&str], why: &str) -> io::Result<Self> {
        let mut command = command(under)?;
        command.args(args);
        let why = why.into();
        Ok(Self { command, why })
    }

    fn door(scheme: &str, door: &str, why: &str) -> io::Result<Self> {
        let listen = format!("--listen={scheme}{door}");
        Self::new(&[], &[&listen], &format!("cannot listen on {door}: {why}"))
    }

    fn more(arg: &str, why: &str) -> io::Result<Self> {
        Self::new(&[], &[ANY, arg], why)
    }

    fn tls(args: &[&str], why: &str) -> io::Result<Self> {
        let why = format!("cannot listen for TLS: {why}");
        let mut row = Self::new(&[], &["--listen=https://127.0.0.1:0"], &why)?;
        row.command.args(args);
        Ok(row)
    }

    /// what it says is a sentence for people, and nothing shows how we are made
    fn check(self) {
        use dope_test::Child;
        let Self { command, why } = self;
        let done = Child::from(command).output();
        let text = String::from_utf8_lossy(&done.stderr);
        assert_eq!(done.status.code(), Some(1), "{why}: {text}");
        let last = text.lines().last().unwrap_or_default();
        assert!(last.starts_with(&format!("Error: {why}")), "{why}: {text}");
        for inside in ["{", "Native(", "Os {"] {
            assert!(!text.contains(inside), "{text}");
        }
    }
}

/// every start that fails, all at once
fn refused(dir: &path::Path, pair: &dope_test::Cert) -> io::Result<()> {
    use std::{net::UdpSocket, os::unix::net::UnixListener, thread::scope};
    const TAKEN: &str = "somebody listens there already";
    let socket = dir.join("taken");
    let tcp = net::TcpListener::bind(("127.0.0.1", 0))?;
    let udp = UdpSocket::bind(("127.0.0.1", 0))?;
    let _unix = UnixListener::bind(&socket)?;
    let mut mail = Row::door("h3://", &udp.local_addr()?.to_string(), TAKEN)?;
    mail.command.arg("--cert").arg(&pair.cert);
    mail.command.arg("--key").arg(&pair.key);
    let mut rows = vec![
        Row::door("http://", &tcp.local_addr()?.to_string(), TAKEN)?,
        mail,
        Row::door("unix:", &socket.display().to_string(), TAKEN)?,
    ];
    rows.extend(doors(dir, pair)?);
    rows.extend(papers(dir, pair)?);
    rows.extend(limits(dir)?);
    rows.extend(lacks(dir)?);
    scope(|scope| {
        for row in rows {
            scope.spawn(|| row.check());
        }
    });
    Ok(())
}

/// what is wrong with a door, and with what an author gives
fn doors(dir: &path::Path, pair: &dope_test::Cert) -> io::Result<[Row; 11]> {
    const AWAY: &str = "this host has no such address";
    const NONE: &str = "No such file or directory (os error 2)";
    let long = dir.join("x".repeat(108)).display().to_string();
    let count = format!("its path has {} letters, ", long.len());
    let below = dir.join("none/sock").display().to_string();
    let file = pair.cert.display().to_string();
    let nine = "cannot listen: 9 listeners are given, a server has 1 to 8";
    let second = "cannot listen on 127.0.0.1:0: a server has one listener for HTTP/3";
    let mails = ["--listen=h3://[::1]:0", "--listen=h3://127.0.0.1:0"];
    let mut two = Row::new(&[], &mails, second)?;
    two.command.arg("--cert").arg(&pair.cert);
    two.command.arg("--key").arg(&pair.key);
    let state = format!("the server's state was refused: {NONE}");
    let root = format!("a resource was refused: Cannot open /none ({NONE})");
    Ok([
        Row::door("http://", "192.0.2.1:0", AWAY)?,
        Row::door("http://", "[2001:db8::1]:0", AWAY)?,
        Row::door("unix:", &below, "its folder is not there")?,
        Row::door("unix:", &file, "a file that is no socket stands there")?,
        Row::door("unix:", &long, &count)?,
        two,
        Row::new(&[], &[ANY; 9], nine)?,
        Row::more(
            "--ready=/none/ready",
            &format!("cannot write /none/ready: {NONE}"),
        )?,
        Row::more("--ready=.", "cannot write .: ")?,
        Row::more("--data=/none", &state)?,
        Row::more("--root=/none", &root)?,
    ])
}

/// what is wrong with a certificate and its key
fn papers(dir: &path::Path, pair: &dope_test::Cert) -> io::Result<[Row; 6]> {
    const OTHER: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgB+xCTb8hkl03GbdQ
MAwXrzLDEoaeVMVgPLtdAq7lZMehRANCAASg6AkNzjPb1fVK03tkkX7eaUiozqFu
5Z/neGW20RljDH2JorPvPNZCZ3kUIGNppiM6TGFLg90Q1mLAM6iwlfOk
-----END PRIVATE KEY-----
";
    const NONE: &str = "Cannot read none (";
    let (blank, other) = (dir.join("blank"), dir.join("other"));
    fs::write(&blank, "")?;
    fs::write(&other, OTHER)?;
    let own = pair.cert.display();
    let cert = format!("--cert={own}");
    let key = format!("--key={}", pair.key.display());
    let apart = format!("{} does not belong to {own}", other.display());
    let other = format!("--key={}", other.display());
    let paper = format!("--key={own}");
    let odd = format!("Cannot read {own} (");
    let empty = format!("{} contains no certificates", blank.display());
    let blank = format!("--cert={}", blank.display());
    let bare = "the server names none, as in tls = dope_tls::Rustls, cert = .., key = ..";
    Ok([
        Row::tls(&[&key], NONE)?,
        Row::tls(&[&cert], NONE)?,
        Row::tls(&[&cert, &paper], &odd)?,
        Row::tls(&[&cert, &other], &apart)?,
        Row::tls(&[&blank, &key], &empty)?,
        Row::tls(&["--data=."], bare)?,
    ])
}

/// what Linux refuses this process, and what it refuses one that has no rights
fn limits(dir: &path::Path) -> io::Result<Vec<Row>> {
    const DENIED: &str = "permission denied: a port below 1024 needs CAP_NET_BIND_SERVICE";
    use std::fs::read_to_string;
    let Ok(status) = read_to_string("/proc/self/status") else {
        return Ok(Vec::new());
    };
    let value = |key| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .map(str::trim)
    };
    let cpus = value("Cpus_allowed_list:").expect("the CPUs of this process");
    let first = cpus.split(['-', ',']).next().expect("one CPU");
    let files = "cannot get the file descriptors: 11 are needed, \
                 this process may have 10 (ulimit -n, LimitNOFILE=)";
    let few = "cannot start the workers: 2 workers are wanted, this process may use 1 CPUs";
    let full = ["sh", "-c", "exec \"$@\" > /dev/full", "sh"];
    let untold = "cannot write to stdout: No space left on device (os error 28)";
    let mut rows = vec![
        Row::new(&["taskset", "-c", first], &[ANY, "--workers=2"], few)?,
        Row::new(&["prlimit", "--nofile=10"], &[ANY], files)?,
        Row::new(&full, &["--bind=127.0.0.1:0"], untold)?,
    ];
    if value("CapEff:") == Some("0000000000000000") {
        use std::{fs::DirBuilder, os::unix::fs::DirBuilderExt as _};
        let shut = dir.join("shut");
        DirBuilder::new().mode(0o555).create(&shut)?;
        let shut = shut.join("sock").display().to_string();
        let locked =
            "cannot open the ring of a worker: this user has reached the limit on locked memory";
        rows.extend([
            Row::door("unix:", &shut, DENIED)?,
            Row::new(&["prlimit", "--memlock=0"], &[ANY], locked)?,
            Row::new(
                &["prlimit", "--nproc=1"],
                &[ANY],
                "no thread for worker 0: ",
            )?,
        ]);
        let least = read_to_string("/proc/sys/net/ipv4/ip_unprivileged_port_start")?;
        if least.trim().parse::<u16>().is_ok_and(|least| least > 80) {
            rows.push(Row::door("http://", "127.0.0.1:80", DENIED)?);
        }
    }
    Ok(rows)
}

/// a system without `/proc`, and a site on a file system that does not report changes
fn lacks(dir: &path::Path) -> io::Result<Vec<Row>> {
    use std::fs::create_dir;
    const SPACE: [&str; 4] = ["unshare", "--map-root-user", "--mount", "sh"];
    let site = dir.join("site");
    create_dir(&site)?;
    let site = site.display().to_string();
    let cover = "mount -t ramfs none \"$0\"";
    let may = process::Command::new(SPACE[0])
        .args([&SPACE[1..], &["-c", cover, &site]].concat())
        .output();
    // only root may mount on some systems, and none has these on macOS
    if !may.is_ok_and(|done| done.status.success()) {
        return Ok(Vec::new());
    }
    let row = |at: &str, args: &[&str], why: &str| {
        let run = format!("{cover} && exec \"$@\"");
        Row::new(&[&SPACE[..], &["-c", &run, at]].concat(), args, why)
    };
    let root = format!("--root={site}");
    let odd = format!("a resource was refused: Cannot serve {site}: file system 0x858458f6 does ");
    let bare = "cannot open the ring of a worker: /proc/meminfo is needed: ";
    Ok(vec![
        row("/proc", &[ANY], bare)?,
        row(&site, &[ANY, &root], &odd)?,
    ])
}

/// three connections of TLS, then uploads, and a guest who does not get in: the log says why
fn secure(pair: &dope_test::Cert) -> io::Result<()> {
    let marker = pair.cert.with_extension("ready");
    let [door] = dope_test::Server::free()?;
    let mut command = command(&[])?;
    command
        .arg(format!("--listen=h1-tls://{door}"))
        .arg("--key")
        .arg(&pair.key)
        .arg("--cert")
        .arg(&pair.cert)
        .arg("--ready")
        .arg(&marker);
    let child = ready(&mut command, &marker);
    let told = asks(door, &pair.cert).and_then(|()| bare(door));
    let said = stop(child);
    told?;
    let said = String::from_utf8_lossy(&said);
    let why = "TLS: a guest did not get in, from 127.0.0.1: the peer does not speak TLS here";
    assert!(said.contains(why), "{said}");
    Ok(())
}

/// speaks HTTP where TLS is spoken, and hears an alert
fn bare(door: net::SocketAddr) -> io::Result<()> {
    use std::io::{Read as _, Write as _};
    let mut peer = dope_test::Server::reach(door)?;
    peer.write_all(b"GET / HTTP/1.1\r\nHost: a\r\n\r\n")?;
    let mut said = Vec::new();
    peer.read_to_end(&mut said)?;
    assert_eq!(said.first(), Some(&21), "{said:?}");
    Ok(())
}

type Peer = rustls::StreamOwned<rustls::ClientConnection, net::TcpStream>;

/// a body in records of `size` letters that all come at once, many times what one turn opens
fn uploads(peer: &mut Peer, size: usize) -> io::Result<()> {
    use std::io::Write as _;
    const RECORD: usize = 22;
    let count = 200_000 / (size + RECORD);
    let head = format!("Content-Length: {}\r\n\r\n", count * size);
    let mut wire = Vec::new();
    write!(
        peer.conn.writer(),
        "POST /size HTTP/1.1\r\nHost: a\r\n{head}"
    )?;
    for _ in 0..count {
        peer.conn.writer().write_all(&vec![7; size])?;
        while peer.conn.wants_write() {
            peer.conn.write_tls(&mut wire)?;
        }
    }
    peer.sock.write_all(&wire)?;
    let want = (count * size).to_string();
    http::Answer::read(peer, false)?.check(200, want.as_bytes());
    Ok(())
}

/// three connections of TLS, three questions each, then uploads
fn asks(door: net::SocketAddr, cert: &path::Path) -> io::Result<()> {
    use dope_tls::{Client, Trust};
    use std::sync::Arc;
    let roots = Trust::roots(Some(cert)).expect("the certificate");
    let config = Arc::new(Client::config(roots, &[], None).expect("config"));
    for _ in 0..3 {
        let name = "localhost".try_into().expect("name");
        let conn = rustls::ClientConnection::new(config.clone(), name).expect("client");
        let mut peer = Peer::new(conn, dope_test::Server::reach(door)?);
        for _ in 0..3 {
            http::Answer::ask(&mut peer, "GET /", "")?.check(200, b"x");
        }
        for size in [1, 100, 500] {
            uploads(&mut peer, size)?;
        }
    }
    Ok(())
}

/// both workers answer behind one socket of the file system, the second as soon as it has its CPU
fn both(socket: &path::Path) -> io::Result<()> {
    use std::collections::BTreeSet;
    let dial = || {
        use std::os::unix::net::UnixStream;
        let peer = UnixStream::connect(socket)?;
        peer.set_read_timeout(Some(WAIT))?;
        io::Result::Ok(peer)
    };
    http::Answer::ask(&mut dial()?, "GET /", "")?.check(200, b"x");
    let begin = time::Instant::now();
    let mut seen = BTreeSet::new();
    while seen.len() < 2 {
        assert!(begin.elapsed() < WAIT, "one worker answers everybody");
        let answer = http::Answer::ask(&mut dial()?, "GET /worker", "")?;
        assert_eq!(answer.status, 200, "{answer:?}");
        seen.insert(answer.body);
    }
    Ok(())
}

/// one port for both families: a door for each, or one that leaves the other what it has not
fn families(dir: &path::Path) -> io::Result<()> {
    if net::TcpListener::bind("[::1]:0").is_err() {
        return Ok(());
    }
    let marker = dir.join("families");
    for host in ["0.0.0.0", "127.0.0.1"] {
        let [door] = dope_test::Server::free()?;
        let port = door.port();
        let mut command = command(&[])?;
        command
            .args(["--workers", "2"])
            .arg(format!("--listen=http://{host}:{port}"))
            .arg(format!("--listen=http://[::]:{port}"))
            .arg("--ready")
            .arg(&marker);
        let child = ready(&mut command, &marker);
        let told = hears(port);
        stop(child);
        told?;
    }
    Ok(())
}

fn hears(port: u16) -> io::Result<()> {
    for peer in ["127.0.0.1", "::1"] {
        let addr = net::SocketAddr::new(peer.parse().expect("an address"), port);
        let mut peer = dope_test::Server::reach(addr)?;
        http::Answer::ask(&mut peer, "GET /", "")?.check(200, b"x");
    }
    Ok(())
}

/// told to end it ends well, and what it has said on stderr
fn stop(child: process::Child) -> Vec<u8> {
    let status = process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("signal");
    assert!(status.success());
    let done = child.wait_with_output().expect("exit");
    assert_eq!(done.status.code(), Some(0), "{done:?}");
    done.stderr
}

/// what a server says from its start to its end
fn says() -> io::Result<()> {
    use std::io::BufReader;
    let [addr] = dope_test::Server::free()?;
    let addr = addr.to_string();
    let mut command = command(&[])?;
    command.arg("--bind").arg(&addr);
    let mut child = command.spawn()?;
    let mut line = String::new();
    BufReader::new(child.stdout.take().expect("stdout")).read_line(&mut line)?;
    assert_eq!(line, format!("counter listening on {addr}\n"));
    let told = counter(&addr);
    let text = String::from_utf8(stop(child)).expect("text");
    told?;
    let lines: Vec<_> = text.lines().filter_map(|line| line.get(24..)).collect();
    let want = [
        "  INFO [0] visit 1",
        "  INFO [0] visit 2",
        "  INFO [0] visit 3",
        "  WARN [0] all 3 connections are taken, one ends for each that comes",
        "  INFO [0] visit 4",
    ];
    assert_eq!(lines, want, "{text}");
    assert!(text.lines().any(|line| line == "4 at the end"), "{text}");
    Ok(())
}

/// three connections are all it takes: the fourth comes in, and one that is at rest goes for it
fn counter(addr: &str) -> io::Result<()> {
    let mut held = Vec::new();
    for byte in b'1'..=b'4' {
        use std::io::Write as _;
        let mut peer = net::TcpStream::connect(addr)?;
        peer.write_all(b"GET / HTTP/1.1\r\nHost: a\r\n\r\n")?;
        peer.set_read_timeout(Some(WAIT))?;
        http::Answer::read(&mut peer, false)?.check(200, &[byte]);
        held.push(peer);
    }
    let ends = held.iter().filter_map(|peer| {
        peer.set_read_timeout(Some(time::Duration::from_millis(100)))
            .ok()?;
        peer.peek(&mut [0]).ok()
    });
    assert_eq!(ends.collect::<Vec<_>>(), [0], "one of them has ended");
    Ok(())
}

/// a socket of the file system, that goes with its program
fn file(dir: &path::Path) -> io::Result<()> {
    let socket = dir.join("sock");
    let marker = socket.with_extension("ready");
    let mut command = command(&[])?;
    command
        .args(["--workers", "2", "--listen"])
        .arg(format!("unix:{}", socket.display()))
        .arg("--ready")
        .arg(&marker);
    let child = ready(&mut command, &marker);
    let told = both(&socket);
    stop(child);
    told?;
    assert!(!socket.exists());
    Ok(())
}

/// a server that was killed starts again at once, whatever it has left behind; it says if a worker has no HTTP/3
fn again(dir: &path::Path, pair: &dope_test::Cert) -> io::Result<()> {
    use dope::native::Host;
    use dope_sys::socket::Prepare as _;
    let socket = dir.join("again");
    let marker = socket.with_extension("ready");
    let [door, mail] = dope_test::Server::free()?;
    let mut command = command(&[])?;
    command
        .args(["--workers", "2"])
        .arg(format!("--listen=http://{door}"))
        .arg(format!("--listen=h3://{mail}"))
        .arg(format!("--listen=unix:{}", socket.display()))
        .arg("--ready")
        .arg(&marker)
        .arg("--cert")
        .arg(&pair.cert)
        .arg("--key")
        .arg(&pair.key);
    for _ in 0..10 {
        let mut child = ready(&mut command, &marker);
        child.kill().expect("kill");
        child.wait().expect("end");
        assert!(socket.exists());
    }
    let child = ready(&mut command, &marker);
    let told = both(&socket);
    let text = String::from_utf8(stop(child)).expect("text");
    told?;
    let is_said = text.contains(&format!("{mail}: one worker of 2 serves HTTP/3"));
    assert_ne!(is_said, Host::STEERS, "{text}");
    assert!(!socket.exists());
    Ok(())
}

fn main() -> Result<(), run::Error> {
    use dope_test::Dir;
    let inputs: Inputs = clap::Parser::parse();
    if inputs.bind.is_some() {
        return Counter::run(inputs);
    }
    if inputs.data.is_some() || inputs.root != path::Path::new(".") {
        return Keeper::run(inputs);
    }
    if !inputs.listen.is_empty() {
        return Local::run(inputs);
    }
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "start");
    let pair = dope_test::Cert::new(&dir).expect("certificate");
    refused(&dir, &pair).expect("refused");
    secure(&pair).expect("secure");
    says().expect("says");
    file(&dir).expect("file");
    families(&dir).expect("families");
    again(&dir, &pair).expect("again");
    println!("start ok");
    Ok(())
}
