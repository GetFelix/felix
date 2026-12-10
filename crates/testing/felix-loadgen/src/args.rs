//! Command-line flags. Parsed by hand: the instrument has one flat set of
//! them, and `--help` is the documentation.

use anyhow::{Context, Result, bail};

use felix_loadgen::{
    Common, IngestOptions, QueueOptions, ResumeOptions, Scenario, SubscribeOptions,
};

/// What the command line asked for.
pub(crate) struct Args {
    pub(crate) common: Common,
    pub(crate) scenario: Scenario,
}

/// Print the flags and exit with status 2.
pub(crate) fn usage() -> ! {
    eprintln!(
        "felix-loadgen — drive a remote Felix cluster and measure it

  --brokers <addr,addr,...>   client-facing broker addresses (required)
  --tenant <id>               tenant to authenticate as (required)
  --token <jwt>               Felix token, or --token-file <path>
  --namespace <ns>            default: default
  --scenario <name>           pubsub | cache | counter | watch | queue | retained |
                              ingest | subscribe | resume | failover |
                              mqtt-publish | mqtt-subscribe (required)
  --stream <name>             stream for pubsub, queue, ingest, subscribe (default: perf)
  --keys <n>                  ingest: spread batches over n routing keys (default 0,
                              unkeyed -- every record lands on shard 0)
  --shards <n>                ingest: the stream's shard count, so --keys can be chosen
                              to cover every shard (default: ask the broker); queue: the
                              stream's shard count, records dealt over them in turn (default 1)
  --poll-batch <n>            queue: most records one group poll asks for (default 512)
  --consumers <n>             queue: consumers on each shard, each with its own
                              connection (default 1)
  --in-flight <n>             ingest: acked batches each publisher keeps outstanding
                              (default 0, fire-and-forget)
  --no-cluster                ingest: plain connections spread over the brokers; a
                              non-owner forwards each batch. Without it, ingest shares one
                              cluster client per generator that sends each shard's records
                              straight to the shard's leader, at any --batch, fire-and-forget
                              too. Set --keys so records spread over the shards
  --cluster                   accepted and ignored: cluster mode is the default
  --kill-file <path>          failover: file the harness writes the leader's kill
                              time (unix seconds) to before the run ends; needs
                              --start-at and --duration-secs
  --mqtt-addrs <a,b,...>      mqtt-publish, mqtt-subscribe: plain-TCP MQTT listeners
                              (host:port); a subscriber needs the shard's leader
  --mqtt-topic-prefix <p>     mqtt-publish, mqtt-subscribe: the mounted prefix (default:
                              bench/); --in-flight sets the window, --concurrency the
                              publishing connections, --fanout the subscribers;
                              --rate and --start-at pace a publisher
  --direct                    subscribe: connect each subscriber to one of --brokers
                              (round robin) and read shard 0 there, instead of following
                              the shard to its leader. A NotLeader answer is followed one
                              hop and counted as `redirected`. The stream must have one shard
  --resume-span <n>           resume: records read after each resume (default 100)
  --resume-history <n>        resume: wait for n records, then resume at offsets in
                              [0, n - span] (default 20 x --resume-span)
  --duration-secs <n>         ingest: publish for n seconds instead of --total records;
                              subscribe, resume: how long to count (required)
  --start-at <unix-secs>      ingest, subscribe, mqtt-subscribe, mqtt-publish with
                              --rate: connect, then start at this wall-clock
                              time (fractional seconds), so generators overlap
  --rate <n>                  ingest, mqtt-publish, pubsub: publish n records/s in total across publishers
                              (default: as fast as acks allow)
  --stamp-send-time           ingest: put the wall-clock send time in each payload's first
                              8 bytes; subscribe: report delivery latency from it (needs
                              the machines' clocks in sync)
  --cache <name>              cache scope for cache/counter/watch (default: perf)
  --warmup <n>                discarded operations (default: 2000)
  --total <n>                 measured operations (default: 20000)
  --payload-bytes <n>         payload size (default: 256)
  --fanout <n>                subscribers or watchers (default: 1)
  --slow-subscribers <n>      make the last n pubsub subscribers dawdle (default: 0)
  --slow-delay-ms <n>         per-delivery delay for a slow subscriber (default: 0)
  --batch <n>                 publish batch size; 1 = per-message ack (default: 1)
  --binary                    binary publish framing (no per-message ack)
  --via-entry                 pubsub: publish through the first broker, which relays
                              to the shard's owner, instead of to the owner directly
  --concurrency <n>           workers for cache/counter, publishers for ingest, clients
                              the subscribe fanout is spread over (default: 8)
  --environment <label>       stamped into LOADGEN_JSON (default: unknown)

Certificates are accepted without verification — brokers self-sign and
publish nothing to verify against. Run this only against a cluster you own,
on a network you own."
    );
    std::process::exit(2);
}

/// Read the process arguments. `--help` and an unknown flag exit through
/// [`usage`].
pub(crate) fn parse_args() -> Result<Args> {
    let mut brokers = Vec::new();
    let mut tenant = None;
    let mut token = None;
    let mut namespace = "default".to_string();
    let mut scenario = None;
    let mut stream = "perf".to_string();
    let mut cache = "perf".to_string();
    let mut warmup = 2000usize;
    let mut total = 20000usize;
    let mut payload_bytes = 256usize;
    let mut fanout = 1usize;
    let mut batch = 1usize;
    let mut binary = false;
    let mut via_entry = false;
    let mut concurrency = 8usize;
    let mut ingest = IngestOptions::default();
    let mut kill_file = String::new();
    let mut mqtt_addrs: Vec<String> = Vec::new();
    let mut mqtt_prefix = "bench/".to_string();
    let mut environment = "unknown".to_string();
    let mut slow_subscribers = 0usize;
    let mut slow_delay_ms = 0u64;
    let mut direct = false;
    let mut resume_span = 100usize;
    let mut resume_history: Option<u64> = None;
    let mut queue = QueueOptions::default();

    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = |name: &str| -> Result<String> {
            args.next().with_context(|| format!("{name} needs a value"))
        };
        match flag.as_str() {
            "--brokers" => {
                for part in value("--brokers")?.split(',') {
                    brokers.push(
                        part.trim().parse().with_context(|| {
                            format!("--brokers entry {part:?} is not host:port")
                        })?,
                    );
                }
            }
            "--tenant" => tenant = Some(value("--tenant")?),
            "--token" => token = Some(value("--token")?),
            "--token-file" => {
                let path = value("--token-file")?;
                token = Some(read_token_file(&path)?);
            }
            "--namespace" => namespace = value("--namespace")?,
            "--scenario" => scenario = Some(value("--scenario")?),
            "--stream" => stream = value("--stream")?,
            "--cache" => cache = value("--cache")?,
            "--warmup" => warmup = value("--warmup")?.parse().context("--warmup")?,
            "--total" => total = value("--total")?.parse().context("--total")?,
            "--payload-bytes" => {
                payload_bytes = value("--payload-bytes")?
                    .parse()
                    .context("--payload-bytes")?
            }
            "--fanout" => fanout = value("--fanout")?.parse().context("--fanout")?,
            "--slow-subscribers" => {
                slow_subscribers = value("--slow-subscribers")?
                    .parse()
                    .context("--slow-subscribers")?
            }
            "--slow-delay-ms" => {
                slow_delay_ms = value("--slow-delay-ms")?
                    .parse()
                    .context("--slow-delay-ms")?
            }
            "--batch" => batch = value("--batch")?.parse().context("--batch")?,
            "--binary" => binary = true,
            "--via-entry" => via_entry = true,
            // How many distinct routing keys to spread the batches over.
            // 0 keeps the unkeyed behaviour, where every record resolves to
            // shard 0 regardless of the stream's shard count -- which is what
            // made every multi-shard measurement so far a single-shard one.
            "--keys" => ingest.keys = value("--keys")?.parse().context("--keys")?,
            "--shards" => {
                let shards: u32 = value("--shards")?.parse().context("--shards")?;
                ingest.shards = Some(shards);
                queue.shards = shards;
            }
            "--poll-batch" => {
                queue.poll_batch = value("--poll-batch")?.parse().context("--poll-batch")?
            }
            "--consumers" => {
                queue.consumers = value("--consumers")?.parse().context("--consumers")?
            }
            "--in-flight" => {
                ingest.in_flight = value("--in-flight")?.parse().context("--in-flight")?
            }
            "--duration-secs" => {
                let secs: f64 = value("--duration-secs")?
                    .parse()
                    .context("--duration-secs")?;
                ingest.duration = Some(std::time::Duration::from_secs_f64(secs));
            }
            "--start-at" => {
                let secs: f64 = value("--start-at")?.parse().context("--start-at")?;
                ingest.start_at =
                    Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs_f64(secs));
            }
            "--kill-file" => kill_file = value("--kill-file")?,
            "--mqtt-addrs" => {
                mqtt_addrs = value("--mqtt-addrs")?
                    .split(',')
                    .map(str::to_string)
                    .collect()
            }
            "--mqtt-topic-prefix" => mqtt_prefix = value("--mqtt-topic-prefix")?,
            "--direct" => direct = true,
            "--resume-history" => {
                resume_history = Some(
                    value("--resume-history")?
                        .parse()
                        .context("--resume-history")?,
                )
            }
            "--resume-span" => {
                resume_span = value("--resume-span")?.parse().context("--resume-span")?
            }
            "--rate" => ingest.rate = Some(value("--rate")?.parse().context("--rate")?),
            "--stamp-send-time" => ingest.stamp_send_time = true,
            // Cluster mode is the default; the flag stays so old scripts and the gate keep working.
            "--cluster" => {}
            "--no-cluster" => ingest.direct = true,
            "--concurrency" => {
                concurrency = value("--concurrency")?.parse().context("--concurrency")?
            }
            "--environment" => environment = value("--environment")?,
            "--help" | "-h" => usage(),
            other => {
                eprintln!("unknown flag {other}");
                usage();
            }
        }
    }

    if brokers.is_empty() {
        bail!("--brokers is required");
    }
    let tenant = tenant.context("--tenant is required")?;
    let token = token.context("--token or --token-file is required")?;
    let scenario = scenario.context("--scenario is required")?;

    let scenario = match scenario.as_str() {
        "pubsub" => Scenario::Pubsub {
            stream,
            binary,
            via_entry,
            rate: ingest.rate,
        },
        "cache" => Scenario::Cache { cache },
        "counter" => Scenario::Counter { cache },
        "watch" => Scenario::Watch { cache },
        "queue" => Scenario::Queue {
            stream,
            options: queue,
        },
        "retained" => Scenario::Retained { cache },
        "subscribe" => Scenario::Subscribe {
            stream,
            options: SubscribeOptions {
                duration: ingest.duration.context("subscribe needs --duration-secs")?,
                start_at: ingest.start_at,
                stamp_send_time: ingest.stamp_send_time,
                direct,
            },
        },
        "resume" => Scenario::Resume {
            stream,
            options: ResumeOptions {
                duration: ingest.duration.context("resume needs --duration-secs")?,
                start_at: ingest.start_at,
                span: resume_span,
                history: resume_history.unwrap_or(resume_span as u64 * 20),
            },
        },
        "failover" => Scenario::Failover {
            stream,
            duration: ingest.duration.context("failover needs --duration-secs")?,
            start_at: ingest.start_at,
            kill_file: kill_file.into(),
        },
        "mqtt-publish" => Scenario::MqttPublish {
            addrs: mqtt_addrs,
            topic_prefix: mqtt_prefix,
            window: ingest.in_flight.max(1),
            duration: ingest
                .duration
                .context("mqtt-publish needs --duration-secs")?,
            rate: ingest.rate,
            start_at: ingest.start_at,
        },
        "mqtt-subscribe" => Scenario::MqttSubscribe {
            addrs: mqtt_addrs,
            topic_prefix: mqtt_prefix,
            duration: ingest
                .duration
                .context("mqtt-subscribe needs --duration-secs")?,
            start_at: ingest.start_at,
        },
        "ingest" => Scenario::Ingest {
            stream,
            options: ingest,
        },
        other => bail!(
            "unknown scenario {other:?} (pubsub | cache | counter | watch | queue | retained | ingest | subscribe | resume | failover | mqtt-publish | mqtt-subscribe)"
        ),
    };

    let mut common = Common::new(brokers, tenant, namespace, token);
    common.warmup = warmup;
    common.total = total;
    common.payload_bytes = payload_bytes;
    common.fanout = fanout;
    common.batch = batch;
    common.concurrency = concurrency;
    common.environment = environment;
    common.slow_subscribers = slow_subscribers;
    common.slow_delay = std::time::Duration::from_millis(slow_delay_ms);
    Ok(Args { common, scenario })
}

/// An empty token file is an error, not an anonymous run: an MQTT client with
/// no token connects as the anonymous tenant, and a cluster broker refuses it.
fn read_token_file(path: &str) -> Result<String> {
    let token = std::fs::read_to_string(path).with_context(|| format!("read {path}"))?;
    let token = token.trim();
    if token.is_empty() {
        bail!("{path} is empty");
    }
    Ok(token.to_string())
}

#[cfg(test)]
mod token_file_tests {
    use super::read_token_file;

    #[test]
    fn an_empty_token_file_is_refused() {
        let dir = std::env::temp_dir().join(format!("loadgen-token-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("client.jwt");
        std::fs::write(&path, "\n").unwrap();
        assert!(read_token_file(path.to_str().unwrap()).is_err());
        std::fs::write(&path, "abc\n").unwrap();
        assert_eq!(read_token_file(path.to_str().unwrap()).unwrap(), "abc");
        std::fs::remove_dir_all(&dir).ok();
    }
}
