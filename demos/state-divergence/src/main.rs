//! # Felix demo: local state divergence
//!
//! ## What this shows
//! Consumers maintaining a local copy of a config keyspace from a change stream
//! on an in-memory stream that drops on overflow. One consumer stalls briefly
//! and records are dropped for it. Its subscription ends with
//! `SubscriptionDropped`, so it knows its copy is wrong: it subscribes again,
//! reloads from the source of record, and ends up correct.
//!
//! ## Why this demo exists
//! This is the counterpart to the slow-consumer-isolation demo. That one shows
//! Felix's shipped strength, a slow consumer never holds up the rest; this one
//! shows what that costs a consumer holding state, and how it recovers.
//!
//! For an event feed, a dropped message means a consumer missed one update. For a
//! consumer maintaining a local copy of state, a dropped message means its local
//! copy is wrong. Before `subscription_dropped`, nothing told it so and the copy
//! stayed wrong after everything settled. The report still shows how many keys
//! were wrong at the moment the consumer was told, which is the divergence it
//! would have kept.
//!
//! ## Honest limits
//! Single-node, loopback. The divergence shown here is a property of at-most-once
//! delivery, not of any particular scale. The reload reads an in-process copy of
//! the publisher's values; a real consumer reloads from wherever the state is
//! kept, or uses a log-backed cache or a durable stream and never needs to.

mod render;
mod scenario;

use anyhow::{Result, bail};
use scenario::{Mode, Outcome, RunConfig};
use std::io::IsTerminal;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct DemoArgs {
    pub rate: u64,
    pub keys: usize,
    pub consumers: usize,
    pub payload_bytes: usize,
    pub queue_capacity: usize,
    pub phase_secs: u64,
    pub modes: Vec<Mode>,
    pub tui: bool,
}

impl Default for DemoArgs {
    fn default() -> Self {
        Self {
            // A control-plane change feed, not a firehose. Real configuration is
            // thousands of keys changing a few hundred times a second; at firehose
            // rates over a tiny keyspace every key is rewritten constantly and
            // divergence repairs itself before it can be observed.
            rate: 400,
            keys: 2_000,
            consumers: 3,
            payload_bytes: 64,
            queue_capacity: 512,
            phase_secs: 4,
            modes: vec![Mode::Lossy, Mode::Lossless],
            tui: true,
        }
    }
}

fn parse_args<I: Iterator<Item = String>>(args: I) -> Result<DemoArgs> {
    let mut out = DemoArgs::default();
    let args: Vec<String> = args.collect();
    let mut idx = 0;
    while idx < args.len() {
        let take = |idx: &mut usize| -> Result<String> {
            *idx += 1;
            match args.get(*idx) {
                Some(value) => Ok(value.clone()),
                None => bail!("missing value for {}", args[*idx - 1]),
            }
        };
        match args[idx].as_str() {
            "--rate" => out.rate = take(&mut idx)?.parse()?,
            "--keys" => out.keys = take(&mut idx)?.parse()?,
            "--consumers" => out.consumers = take(&mut idx)?.parse()?,
            "--payload" => out.payload_bytes = take(&mut idx)?.parse()?,
            "--queue-capacity" => out.queue_capacity = take(&mut idx)?.parse()?,
            "--duration" => out.phase_secs = take(&mut idx)?.parse()?,
            "--mode" => {
                out.modes = match take(&mut idx)?.as_str() {
                    "lossy" => vec![Mode::Lossy],
                    "lossless" => vec![Mode::Lossless],
                    "both" => vec![Mode::Lossy, Mode::Lossless],
                    other => bail!("unknown mode {other}; expected lossy, lossless, or both"),
                }
            }
            "--no-tui" => out.tui = false,
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            other => bail!("unknown argument: {other}"),
        }
        idx += 1;
    }
    if out.consumers < 2 {
        bail!(
            "--consumers must be at least 2 so a healthy copy can be compared against a diverged one"
        );
    }
    Ok(out)
}

fn print_usage() {
    println!(
        "\
Felix demo: local state divergence

Consumers hold a local copy of a config keyspace built from a change stream. One
stalls and has changes dropped; it is told, reloads, and ends up correct.

  --rate N            changes published per second (default 400)
  --keys N            size of the config keyspace (default 2000)
  --consumers N       consumer count, >= 2 (default 3)
  --payload N         payload bytes (default 64)
  --queue-capacity N  subscriber queue depth (default 512, the broker default)
  --duration N        seconds per phase; a run is 5 phases (default 4)
  --mode M            lossy | lossless | both (default both)
  --no-tui            plain text instead of the terminal UI
  -h, --help          this message
"
    );
}

pub async fn run_demo(args: DemoArgs) -> Result<Vec<Outcome>> {
    let interactive = args.tui && std::io::stdout().is_terminal();
    if args.tui && !interactive {
        eprintln!("stdout is not a terminal; using plain output");
    }
    let mut outcomes = Vec::new();
    for mode in args.modes.clone() {
        let config = RunConfig {
            mode,
            keys: args.keys,
            consumers: args.consumers,
            rate: args.rate,
            payload_bytes: args.payload_bytes,
            queue_capacity: args.queue_capacity,
            phase_secs: args.phase_secs,
        };
        let outcome = if interactive {
            render::run_with_tui(config).await?
        } else {
            render::run_with_plain(config).await?
        };
        outcomes.push(outcome);
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    Ok(outcomes)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args(std::env::args().skip(1))?;
    let outcomes = run_demo(args).await?;
    render::print_report(&outcomes);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_args_requires_two_consumers() {
        let err = parse_args(["--consumers", "1"].iter().map(|s| s.to_string()))
            .expect_err("need a healthy consumer to compare against");
        assert!(err.to_string().contains("at least 2"));
    }

    /// The claim this demo exists to make: under production defaults a consumer
    /// that misses updates is told so, which is what lets it repair its copy.
    /// Its copy was wrong when it was told, and once it reloads and everything
    /// settles every consumer is correct, without blocking the publisher.
    ///
    /// Before `subscription_dropped`, the stalled consumer got no signal and this
    /// test asserted that its copy stayed wrong.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lossy_mode_tells_the_stalled_consumer_so_it_can_reload() {
        let args = DemoArgs {
            rate: 400,
            keys: 500,
            consumers: 3,
            payload_bytes: 64,
            queue_capacity: 64,
            phase_secs: 2,
            modes: vec![Mode::Lossy],
            tui: false,
        };
        let outcomes = tokio::time::timeout(Duration::from_secs(120), run_demo(args))
            .await
            .expect("demo should finish inside the timeout")
            .expect("demo run");
        let run = outcomes.first().expect("one outcome");
        assert!(
            run.ended_early().is_empty(),
            "a subscription ended before the run did, so this says nothing about \
             delivery semantics: {:?}",
            run.ended_early()
        );

        let stalled = run.stalled().expect("a stalled consumer");
        assert!(
            stalled.told > 0,
            "records were dropped for the stalled consumer, so its subscription \
             should have ended with SubscriptionDropped; consumers: {:?}",
            run.consumers
        );
        assert!(
            stalled.wrong_when_told > 0,
            "the stalled consumer's copy should have been wrong when it was told, \
             or the notice told it nothing; consumers: {:?}",
            run.consumers
        );
        // A healthy consumer on a loaded machine can have an event dropped by
        // its own client queue too. It is told the same way and reloads, so it
        // ends up correct as well.
        assert_eq!(
            run.total_wrong(),
            0,
            "every consumer that was told reloaded, so none should be wrong once \
             everything settled; consumers: {:?}",
            run.consumers
        );
    }

    /// The other half: configuring every checkpoint to block removes the divergence
    /// entirely. This is what makes the demo a comparison rather than a complaint.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lossless_mode_converges_every_consumer() {
        let args = DemoArgs {
            rate: 400,
            keys: 500,
            consumers: 3,
            payload_bytes: 64,
            queue_capacity: 64,
            phase_secs: 2,
            modes: vec![Mode::Lossless],
            tui: false,
        };
        let outcomes = tokio::time::timeout(Duration::from_secs(120), run_demo(args))
            .await
            .expect("demo should finish inside the timeout")
            .expect("demo run");
        let run = outcomes.first().expect("one outcome");
        assert!(
            run.ended_early().is_empty(),
            "a subscription ended before the run did, so this says nothing about \
             delivery semantics: {:?}",
            run.ended_early()
        );

        assert_eq!(
            run.total_wrong(),
            0,
            "blocking at every checkpoint should leave every consumer correct; \
             consumers: {:?}",
            run.consumers
        );
        assert!(
            run.consumers
                .iter()
                .all(|consumer| consumer.applied == run.published),
            "blocking at every checkpoint should deliver every published change; \
             published={}, consumers: {:?}",
            run.published,
            run.consumers
        );
    }
}
