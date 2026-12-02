use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    process::ExitCode,
    thread,
    time::{Duration, Instant},
};

use dope_test::harness::server::Pair;
use sark_fiber::server::Serve as _;
use sark_http::payload::response::status::Code;

pub mod input;
mod listener;
mod worker;

#[sark::static_response(Code::OK, b"hello")]
struct Hello;

sark::define_route! {
    Smoke: () => { GET "/hello" => Hello, }
}

const REQUEST: &[u8] = b"GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n";

fn requests(bind: SocketAddr, until: Instant, count: &mut u64) -> io::Result<()> {
    let socket = TcpStream::connect_timeout(&bind, Duration::from_secs(2))?;
    socket.set_nodelay(true)?;
    socket.set_read_timeout(Some(Duration::from_secs(2)))?;
    socket.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut stream = BufReader::new(socket);
    let mut line = Vec::new();
    while Instant::now() < until {
        stream.get_mut().write_all(REQUEST)?;
        let mut head = (&mut stream).take(4096);
        line.clear();
        head.read_until(b'\n', &mut line)?;
        if line != b"HTTP/1.1 200 OK\r\n" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected status",
            ));
        }
        let mut correct_length = false;
        loop {
            line.clear();
            if head.read_until(b'\n', &mut line)? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "incomplete response head",
                ));
            }
            if line == b"\r\n" {
                break;
            }
            if line.eq_ignore_ascii_case(b"content-length: 5\r\n") {
                correct_length = true;
            }
        }
        if !correct_length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected content length",
            ));
        }
        let mut body = [0; 5];
        stream.read_exact(&mut body)?;
        if &body != b"hello" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected body",
            ));
        }
        *count += 1;
    }
    Ok(())
}

fn exercise(bind: SocketAddr, config: &input::Smoke) -> io::Result<ExitCode> {
    let started = Instant::now();
    let until = started
        .checked_add(config.duration)
        .ok_or(io::ErrorKind::InvalidInput)?;
    let mut failed = 0;
    let mut total = 0;
    thread::scope(|scope| -> io::Result<()> {
        let mut clients = Vec::new();
        clients
            .try_reserve_exact(usize::from(config.connections.get()))
            .map_err(io::Error::other)?;
        for _ in 0..config.connections.get() {
            let client = thread::Builder::new().spawn_scoped(scope, || {
                let mut count = 0;
                let result = requests(bind, until, &mut count);
                (count, result)
            })?;
            clients.push(client);
        }
        for client in clients {
            let (count, result) = client
                .join()
                .map_err(|_| io::Error::other("client thread terminated"))?;
            total += count;
            if let Err(error) = result {
                worker::write(format_args!("client: {error}"))?;
                failed += 1;
            }
        }
        Ok(())
    })?;
    let elapsed = started.elapsed();
    writeln!(
        io::stdout().lock(),
        "STANDALONE_SMOKE addr={bind} connections={} duration_secs={} requests={total} errors={failed} elapsed_ms={} rps={:.1}",
        config.connections,
        config.duration.as_secs(),
        elapsed.as_millis(),
        total as f64 / elapsed.as_secs_f64()
    )?;
    Ok(if failed == 0 && total > 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn main() -> io::Result<ExitCode> {
    let config = match input::Smoke::try_parse(listener::CONNECTIONS) {
        Ok(config) => config,
        Err(error) => {
            error.print()?;
            return Ok(ExitCode::from(error.exit_code() as u8));
        }
    };
    let pair = match Pair::listen(config.bind)
        .and_then(|pair| pair.timeouts(Duration::from_secs(2), config.deadline))
    {
        Ok(pair) => pair,
        Err(error) => {
            worker::write(format_args!("listener: {error:?}"))?;
            return Ok(ExitCode::FAILURE);
        }
    };
    let plan = listener::plan(pair.addr());
    match pair.run(
        |context, bound| {
            let (result, output) = Smoke::serve_observed(
                plan.with_bound(bound),
                context,
                (),
                sark_fiber::Config::new(0),
                worker::Output::default(),
            );
            worker::finish_run(result, output).map(|_| ())
        },
        |bind| exercise(bind, &config),
    ) {
        Ok(result) => result,
        Err(error) => {
            worker::write(format_args!("server: {error:?}"))?;
            Ok(ExitCode::FAILURE)
        }
    }
}
