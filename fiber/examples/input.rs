use std::net::{Ipv4Addr, SocketAddr};

use clap::{
    Arg, ArgAction, ArgGroup, ArgMatches, Command, Error, Id, ValueEnum,
    builder::{OsStr, PossibleValue, Str},
    value_parser,
};

fn option(
    id: impl Into<Id>,
    long: impl Into<Str>,
    name: impl Into<Str>,
    source: impl Into<OsStr>,
) -> Arg {
    Arg::new(id)
        .long(long)
        .value_name(name)
        .action(ArgAction::Set)
        .env(source)
}

fn loopback(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, port))
}

pub struct Listener {
    pub bind: SocketAddr,
}

impl Listener {
    pub fn try_parse() -> Result<Self, Error> {
        let mut args = Self::args(Command::new("download")).try_get_matches()?;
        Ok(Self::take(&mut args))
    }

    fn args(command: Command) -> Command {
        command
            .group(ArgGroup::new("Listener").multiple(true).arg("bind"))
            .arg(
                option("bind", "bind", "BIND", "BIND")
                    .help("[default: 127.0.0.1:8080]")
                    .value_parser(value_parser!(SocketAddr)),
            )
    }

    fn take(args: &mut ArgMatches) -> Self {
        Self {
            bind: args.remove_one("bind").unwrap_or_else(|| loopback(8080)),
        }
    }
}

pub struct Redis {
    pub listener: Listener,
    pub upstream: SocketAddr,
}

impl Redis {
    pub fn try_parse() -> Result<Self, Error> {
        let command = Command::new("redis").group(ArgGroup::new("Redis").multiple(true));
        let mut args = Listener::args(command)
            .arg(
                option("upstream", "redis-addr", "UPSTREAM", "REDIS_ADDR")
                    .help("[default: 127.0.0.1:6379]")
                    .value_parser(value_parser!(SocketAddr)),
            )
            .try_get_matches()?;
        Ok(Self {
            listener: Listener::take(&mut args),
            upstream: args
                .remove_one("upstream")
                .unwrap_or_else(|| loopback(6379)),
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub enum PickPolicy {
    RoundRobin,
    LeastInflight,
}

impl ValueEnum for PickPolicy {
    fn value_variants<'a>() -> &'a [Self] {
        &[Self::RoundRobin, Self::LeastInflight]
    }

    fn to_possible_value(&self) -> Option<PossibleValue> {
        let (name, aliases) = match self {
            Self::RoundRobin => ("round-robin", ["round_robin", "rr"]),
            Self::LeastInflight => ("least-inflight", ["least_inflight", "li"]),
        };
        Some(PossibleValue::new(name).aliases(aliases))
    }
}

pub struct Postgres {
    pub listener: Listener,
    pub addr: SocketAddr,
    pub user: String,
    pub secret: String,
    pub database: String,
    pub policy: PickPolicy,
}

impl Postgres {
    pub fn try_parse() -> Result<Self, Error> {
        let command = Command::new("pg").group(ArgGroup::new("Postgres").multiple(true));
        let mut args = Listener::args(command)
            .args([
                option("addr", "pg-addr", "ADDR", "PG_ADDR")
                    .help("[default: 127.0.0.1:5432]")
                    .value_parser(value_parser!(SocketAddr)),
                option("user", "pg-user", "USER", "PG_USER").help("[default: postgres]"),
                option("secret", "pg-password", "SECRET", "PG_PASSWORD")
                    .hide_env_values(true)
                    .hide_default_value(true)
                    .allow_hyphen_values(true),
                option("database", "pg-database", "DATABASE", "PG_DATABASE")
                    .help("[default: postgres]"),
                option("policy", "pg-pick-policy", "POLICY", "PG_PICK_POLICY")
                    .help("[default: round-robin]")
                    .value_parser(value_parser!(PickPolicy))
                    .ignore_case(true),
            ])
            .try_get_matches()?;
        let [user, secret, database] = ["user", "secret", "database"]
            .map(|id| args.remove_one(id).unwrap_or_else(|| "postgres".to_owned()));
        Ok(Self {
            listener: Listener::take(&mut args),
            addr: args.remove_one("addr").unwrap_or_else(|| loopback(5432)),
            user,
            secret,
            database,
            policy: args.remove_one("policy").unwrap_or(PickPolicy::RoundRobin),
        })
    }
}
