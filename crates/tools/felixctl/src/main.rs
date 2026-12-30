//! `felixctl`: publish, subscribe, read caches, inspect the control plane and
//! run benchmarks from the terminal.
//!
//! Data-plane commands use `felix-client`'s public API and nothing else, so
//! this binary doubles as a check that the API is enough to build tools on.
//! Control-plane commands use the REST API. `bench` runs felix-loadgen's
//! scenarios in process.
//!
//! - `cli`: every command and flag, with its help text.
//! - `context`: the config file of named profiles, and layering flags and
//!   `FELIX_*` variables over the chosen profile.
//! - `connect`: TLS, addresses and the client configuration.
//! - `publish`, `subscribe`, `cache`, `topology`: the data-plane commands.
//! - `group`, `counter`: consumer groups and counters, through the brokers.
//! - `controlplane`: the REST client and the read-only commands.
//! - `manage`: the control-plane writes, and confirming destructive ones.
//! - `placement`: the moves, plan and replication views over placement.
//! - `reform`: planning the re-form of Raft groups that lost their majority.
//! - `features`: listing and finalizing fleet features.
//! - `audit`: reading the control plane's audit log.
//! - `backup_point`: recording every shard's committed offsets.
//! - `rbac`: listing, granting and revoking RBAC policies and role
//!   assignments.
//! - `inspect`: operators' read-only views of what the brokers hold.
//! - `delegate`: `data`, which runs the broker binary's own tools.
//! - `bench`: the load-test front end.
//! - `ui`: the local web console over the active context.
//! - `reference`: the Markdown command reference rendered from `cli`.
//! - `output`, `error`, `help`: printing, exit statuses, completions and man
//!   pages.

mod audit;
mod backup_point;
mod bench;
mod cache;
mod cli;
mod connect;
mod context;
mod controlplane;
mod counter;
mod delegate;
mod error;
mod features;
mod group;
mod help;
mod inspect;
mod manage;
mod output;
mod placement;
mod publish;
mod rbac;
mod reference;
mod reform;
mod subscribe;
mod topology;
mod trim;
mod ui;

use std::process::ExitCode;

use clap::Parser;

use crate::cli::{Cli, Command, StreamCommand};
use crate::error::exit_for;
use crate::output::Output;

fn main() -> ExitCode {
    let cli = Cli::parse();
    let out = Output { json: cli.json };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => return report(&out, &anyhow::Error::new(err).context("start the runtime")),
    };
    match runtime.block_on(run(cli, &out)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => report(&out, &err),
    }
}

async fn run(cli: Cli, out: &Output) -> anyhow::Result<()> {
    let Some(command) = &cli.command else {
        return out.text(cli::OVERVIEW);
    };
    let env = |name: &str| std::env::var(name).ok();
    match command {
        Command::Completions(args) => return help::completions(args.shell),
        Command::Reference => return out.text(&reference::markdown()),
        Command::Man(args) => {
            let written = help::man_pages(&args.out_dir)?;
            return out.done(
                &format!(
                    "wrote {} pages to {}",
                    written.len(),
                    args.out_dir.display()
                ),
                serde_json::json!({ "written": written }),
            );
        }
        // Run on the host holding the data, so no context is read.
        Command::Data(command) => return delegate::data(command, cli.broker_bin.clone()),
        _ => {}
    }
    let path = context::config_path(cli.connection.config.as_deref(), &env)?;
    if let Command::Context(command) = command {
        return context::run(command, &cli.connection, &path, out);
    }
    let config = context::ConfigFile::load(&path)?;
    let settings = context::resolve(&cli.connection, &env, &config)?;
    match command {
        Command::Pub(args) => publish::run(args, &settings, out).await,
        Command::Sub(args) => subscribe::run(args, &settings, out).await,
        Command::Cache(command) => cache::run(command, &settings, out).await,
        Command::Topology(args) => topology::run(args, &settings, out).await,
        Command::Group(command) => group::run(command, &settings, out).await,
        Command::Counter(command) => counter::run(command, &settings, out).await,
        Command::Tenant(command) => controlplane::tenant(command, &settings, out).await,
        Command::Namespace(command) => controlplane::namespace(command, &settings, out).await,
        Command::Stream(StreamCommand::Trim(args)) => trim::run(args, &settings, out).await,
        Command::Stream(command) => controlplane::stream(command, &settings, out).await,
        Command::Node(command) => controlplane::node(command, &settings, out).await,
        Command::Shard(command) => controlplane::shard(command, &settings, out).await,
        Command::Placement(command) => placement::run(command, &settings, out).await,
        Command::Raft(command) => reform::run(command, &settings, out).await,
        Command::Features(command) => features::run(command, &settings, out).await,
        Command::Audit(command) => audit::run(command, &settings, out).await,
        Command::BackupPoint(args) => backup_point::run(args, &settings, out).await,
        Command::Rbac(command) => rbac::run(command, &settings, out).await,
        Command::Inspect(command) => inspect::run(command, &settings, out).await,
        Command::Ui(args) => ui::run(args, &settings, out).await,
        Command::Bench(command) => bench::run(command, &settings, out).await,
        Command::Context(_)
        | Command::Completions(_)
        | Command::Man(_)
        | Command::Reference
        | Command::Data(_) => {
            unreachable!("handled above")
        }
    }
}

/// Print `err` to stderr and return its exit status.
fn report(out: &Output, err: &anyhow::Error) -> ExitCode {
    let exit = exit_for(err);
    if out.json {
        eprintln!(
            "{}",
            serde_json::json!({ "error": format!("{err:#}"), "exit": exit.code() })
        );
    } else {
        eprintln!("felixctl: {err:#}");
    }
    ExitCode::from(exit.code())
}
