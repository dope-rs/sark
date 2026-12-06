use std::net::SocketAddr;

use clap::{Parser, ValueEnum};

#[derive(Parser)]
#[command(name = "download")]
pub struct Listener {
    #[arg(long, env = "BIND", default_value = "127.0.0.1:8080")]
    pub bind: SocketAddr,
}

#[derive(Parser)]
#[command(name = "redis")]
pub struct Redis {
    #[command(flatten)]
    pub listener: Listener,
    #[arg(
        long = "redis-addr",
        env = "REDIS_ADDR",
        default_value = "127.0.0.1:6379"
    )]
    pub upstream: SocketAddr,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum PickPolicy {
    #[value(alias = "round_robin", alias = "rr")]
    RoundRobin,
    #[value(name = "least-inflight", alias = "least_inflight", alias = "li")]
    LeastInflight,
}

#[derive(Parser)]
#[command(name = "pg")]
pub struct Postgres {
    #[command(flatten)]
    pub listener: Listener,
    #[arg(long = "pg-addr", env = "PG_ADDR", default_value = "127.0.0.1:5432")]
    pub addr: SocketAddr,
    #[arg(long = "pg-user", env = "PG_USER", default_value = "postgres")]
    pub user: String,
    #[arg(
        long = "pg-password",
        env = "PG_PASSWORD",
        default_value = "postgres",
        hide_env_values = true,
        hide_default_value = true,
        allow_hyphen_values = true
    )]
    pub secret: String,
    #[arg(long = "pg-database", env = "PG_DATABASE", default_value = "postgres")]
    pub database: String,
    #[arg(
        long = "pg-pick-policy",
        env = "PG_PICK_POLICY",
        value_enum,
        ignore_case = true,
        default_value = "round-robin"
    )]
    pub policy: PickPolicy,
}
