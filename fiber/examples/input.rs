use std::net::SocketAddr;

use clap::{
    Arg, ArgAction, ArgGroup, ArgMatches, Command, Error, ValueEnum, builder::PossibleValue,
    value_parser,
};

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
                Arg::new("bind")
                    .long("bind")
                    .value_name("BIND")
                    .action(ArgAction::Set)
                    .env("BIND")
                    .default_value("127.0.0.1:8080")
                    .value_parser(value_parser!(SocketAddr)),
            )
    }

    fn take(args: &mut ArgMatches) -> Self {
        Self {
            bind: args
                .remove_one("bind")
                .unwrap_or_else(|| unreachable!("bind")),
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
                Arg::new("upstream")
                    .long("redis-addr")
                    .value_name("UPSTREAM")
                    .action(ArgAction::Set)
                    .env("REDIS_ADDR")
                    .default_value("127.0.0.1:6379")
                    .value_parser(value_parser!(SocketAddr)),
            )
            .try_get_matches()?;
        Ok(Self {
            listener: Listener::take(&mut args),
            upstream: args
                .remove_one("upstream")
                .unwrap_or_else(|| unreachable!("upstream")),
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
        let arg = |id, long, name, source, fallback| {
            Arg::new(id)
                .long(long)
                .value_name(name)
                .action(ArgAction::Set)
                .env(source)
                .default_value(fallback)
        };
        let command = Command::new("pg").group(ArgGroup::new("Postgres").multiple(true));
        let mut args = Listener::args(command)
            .args([
                arg("addr", "pg-addr", "ADDR", "PG_ADDR", "127.0.0.1:5432")
                    .value_parser(value_parser!(SocketAddr)),
                arg("user", "pg-user", "USER", "PG_USER", "postgres"),
                arg("secret", "pg-password", "SECRET", "PG_PASSWORD", "postgres")
                    .hide_env_values(true)
                    .hide_default_value(true)
                    .allow_hyphen_values(true),
                arg(
                    "database",
                    "pg-database",
                    "DATABASE",
                    "PG_DATABASE",
                    "postgres",
                ),
                arg(
                    "policy",
                    "pg-pick-policy",
                    "POLICY",
                    "PG_PICK_POLICY",
                    "round-robin",
                )
                .value_parser(value_parser!(PickPolicy))
                .ignore_case(true),
            ])
            .try_get_matches()?;
        let listener = Listener::take(&mut args);
        let addr = args
            .remove_one("addr")
            .unwrap_or_else(|| unreachable!("addr"));
        let [user, secret, database] = ["user", "secret", "database"]
            .map(|id| args.remove_one(id).unwrap_or_else(|| unreachable!("field")));
        let policy = args
            .remove_one("policy")
            .unwrap_or_else(|| unreachable!("policy"));
        Ok(Self {
            listener,
            addr,
            user,
            secret,
            database,
            policy,
        })
    }
}
