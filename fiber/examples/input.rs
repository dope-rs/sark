use std::{net::SocketAddr, num::NonZero, time::Duration};

use clap::{
    Arg, ArgMatches, Command, Error,
    builder::{OsStr, Str},
    error::ErrorKind,
    parser::MatchesError,
};

pub struct Download {
    pub bind: SocketAddr,
}

impl Download {
    pub fn try_parse() -> Result<Self, Error> {
        Ok(Self {
            bind: socket(&mut command("download").try_get_matches()?, "bind")?,
        })
    }
}

pub struct Redis {
    pub bind: SocketAddr,
    pub upstream: SocketAddr,
}

pub struct Smoke {
    pub bind: SocketAddr,
    pub connections: NonZero<u16>,
    pub duration: Duration,
    pub deadline: Duration,
}

impl Smoke {
    pub fn try_parse(capacity: usize) -> Result<Self, Error> {
        let mut args = Command::new("smoke")
            .arg(address("bind", "SARK_SMOKE_ADDR", "127.0.0.1:0"))
            .arg(
                argument("connections", "SARK_SMOKE_CONNS", "4")
                    .value_parser(str::parse::<NonZero<u16>>),
            )
            .arg(
                argument("seconds", "SARK_SMOKE_DURATION_SECS", "2")
                    .value_parser(str::parse::<NonZero<u64>>),
            )
            .arg(
                Arg::new("deadline")
                    .long("deadline")
                    .env("SARK_SMOKE_DEADLINE_SECS")
                    .value_parser(str::parse::<NonZero<u64>>),
            )
            .try_get_matches()?;
        let bind = socket(&mut args, "bind")?;
        let count: NonZero<u16> = value("connections", args.try_remove_one("connections"))?;
        if usize::from(count.get()) > capacity {
            return Err(Error::raw(
                ErrorKind::InvalidValue,
                format_args!("--connections exceeds listener capacity {capacity}"),
            ));
        }
        let duration = value("seconds", args.try_remove_one::<NonZero<u64>>("seconds"))?.get();
        let deadline = match args
            .try_remove_one::<NonZero<u64>>("deadline")
            .map_err(|error| Error::raw(ErrorKind::InvalidValue, error))?
        {
            Some(value) => value.get(),
            None => duration
                .checked_add(5)
                .ok_or_else(|| Error::raw(ErrorKind::InvalidValue, "deadline overflows"))?,
        };
        if deadline <= duration || deadline <= 2 {
            return Err(Error::raw(
                ErrorKind::InvalidValue,
                "--deadline must exceed --seconds and the two-second startup timeout",
            ));
        }
        Ok(Self {
            bind,
            connections: count,
            duration: Duration::from_secs(duration),
            deadline: Duration::from_secs(deadline),
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub enum PickPolicy {
    RoundRobin,
    LeastInflight,
}

pub struct Postgres {
    pub bind: SocketAddr,
    pub addr: SocketAddr,
    pub user: String,
    pub secret: String,
    pub database: String,
    pub policy: PickPolicy,
}

impl Redis {
    pub fn try_parse() -> Result<Self, Error> {
        let mut matches = command("redis")
            .arg(address("redis-addr", "REDIS_ADDR", "127.0.0.1:6379"))
            .try_get_matches()?;
        Ok(Self {
            bind: socket(&mut matches, "bind")?,
            upstream: socket(&mut matches, "redis-addr")?,
        })
    }
}

impl Postgres {
    pub fn try_parse() -> Result<Self, Error> {
        let mut matches = command("pg")
            .arg(address("pg-addr", "PG_ADDR", "127.0.0.1:5432"))
            .arg(argument("pg-user", "PG_USER", "postgres"))
            .arg(
                argument("pg-password", "PG_PASSWORD", "postgres")
                    .hide_env_values(true)
                    .hide_default_value(true)
                    .allow_hyphen_values(true),
            )
            .arg(argument("pg-database", "PG_DATABASE", "postgres"))
            .arg(argument("pg-pick-policy", "PG_PICK_POLICY", "round-robin").value_parser(policy))
            .try_get_matches()?;
        Ok(Self {
            bind: socket(&mut matches, "bind")?,
            addr: socket(&mut matches, "pg-addr")?,
            user: value("pg-user", matches.try_remove_one("pg-user"))?,
            secret: value("pg-password", matches.try_remove_one("pg-password"))?,
            database: value("pg-database", matches.try_remove_one("pg-database"))?,
            policy: value("pg-pick-policy", matches.try_remove_one("pg-pick-policy"))?,
        })
    }
}

fn command(name: impl Into<Str>) -> Command {
    Command::new(name).arg(address("bind", "BIND", "127.0.0.1:8080"))
}

fn argument(name: impl Into<Str>, env: impl Into<OsStr>, default: impl Into<OsStr>) -> Arg {
    let name: Str = name.into();
    let env: OsStr = env.into();
    let default: OsStr = default.into();
    Arg::new(name.clone())
        .long(name)
        .default_value(default)
        .env(env)
}

fn address(name: impl Into<Str>, env: impl Into<OsStr>, default: impl Into<OsStr>) -> Arg {
    argument(name, env, default).value_parser(str::parse::<SocketAddr>)
}

fn socket(matches: &mut ArgMatches, id: &str) -> Result<SocketAddr, Error> {
    value(id, matches.try_remove_one(id))
}

fn value<T>(id: &str, result: Result<Option<T>, MatchesError>) -> Result<T, Error> {
    match result {
        Ok(Some(value)) => Ok(value),
        Ok(None) => Err(Error::raw(
            ErrorKind::MissingRequiredArgument,
            format_args!("missing --{id}"),
        )),
        Err(error) => Err(Error::raw(
            ErrorKind::InvalidValue,
            format_args!("invalid --{id}: {error}"),
        )),
    }
}

fn policy(value: &str) -> Result<PickPolicy, Error> {
    if ["round-robin", "round_robin", "rr"]
        .iter()
        .any(|alias| value.eq_ignore_ascii_case(alias))
    {
        Ok(PickPolicy::RoundRobin)
    } else if ["least-inflight", "least_inflight", "li"]
        .iter()
        .any(|alias| value.eq_ignore_ascii_case(alias))
    {
        Ok(PickPolicy::LeastInflight)
    } else {
        Err(Error::raw(
            ErrorKind::InvalidValue,
            "expected round-robin or least-inflight",
        ))
    }
}
