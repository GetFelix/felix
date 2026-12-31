//! Cache commands.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;

use clap::{Args, Subcommand};

use super::root::Confirm;
use super::stream::ConsistencyArg;

/// Where a cache watch resumes from: a single offset for `--key` (or `0` /
/// single-shard prefix watch), or comma-separated `SHARD:OFFSET` pairs for a
/// prefix watch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WatchFromArg {
    Single(u64),
    Shards(BTreeMap<u32, u64>),
}

impl FromStr for WatchFromArg {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if !value.contains(':') {
            return value
                .parse::<u64>()
                .map(Self::Single)
                .map_err(|_| format!("expected OFFSET or SHARD:OFFSET[,...], not {value:?}"));
        }
        let mut map = BTreeMap::new();
        for part in value.split(',') {
            let Some((shard, offset)) = part.split_once(':') else {
                return Err(format!(
                    "expected SHARD:OFFSET pair in {value:?}, not {part:?}"
                ));
            };
            let shard: u32 = shard
                .parse()
                .map_err(|_| format!("invalid shard number {shard:?} in {value:?}"))?;
            let offset: u64 = offset
                .parse()
                .map_err(|_| format!("invalid offset {offset:?} in {value:?}"))?;
            if map.insert(shard, offset).is_some() {
                return Err(format!("duplicate shard {shard} in {value:?}"));
            }
        }
        Ok(Self::Shards(map))
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum CacheCommand {
    /// Print a key's value
    #[command(
        long_about = "Print a key's value as stored. Exits with status 5 when the key is \
                      not set. With --with-version, prints `VERSION<TAB>VALUE`; --json \
                      always includes `version`.",
        after_long_help = "Examples:
  felixctl cache get sessions user-1
  felixctl cache get sessions user-1 --with-version
  felixctl cache get sessions user-1 --json"
    )]
    Get {
        /// Cache name
        cache: String,
        /// Key to read
        key: String,
        /// Prefix plain output with the key's version and a tab
        #[arg(long)]
        with_version: bool,
    },
    /// Set a key
    #[command(
        long_about = "Set a key to VALUE, to the contents of --file, or to all of stdin. \
                      Use --if-absent or --if-version for compare-and-swap.",
        after_long_help = "Examples:
  felixctl cache put sessions user-1 'logged-in'
  felixctl cache put sessions user-1 'logged-in' --ttl-ms 60000
  felixctl cache put sessions user-1 'logged-in' --if-absent
  felixctl cache put sessions user-1 'renewed' --if-version 7
  felixctl cache put config app --file app.json"
    )]
    Put {
        /// Cache name
        cache: String,
        /// Key to set
        key: String,
        /// The value. Without it, --file or stdin is read
        value: Option<String>,
        /// Use this file's contents as the value
        #[arg(long, value_name = "PATH", conflicts_with = "value")]
        file: Option<PathBuf>,
        /// Expire the key after this many milliseconds [default: never]
        #[arg(long, value_name = "MS")]
        ttl_ms: Option<u64>,
        /// Only write when the key has no live value
        #[arg(long, conflicts_with = "if_version")]
        if_absent: bool,
        /// Only write when the key's current version matches VERSION
        #[arg(long, value_name = "VERSION")]
        if_version: Option<u64>,
    },
    /// Delete a key
    #[command(
        long_about = "Delete a key. Deleting a key that is not set succeeds unless \
                      --if-version is given.",
        after_long_help = "Examples:
  felixctl cache del sessions user-1
  felixctl cache del sessions user-1 --if-version 7"
    )]
    Del {
        /// Cache name
        cache: String,
        /// Key to delete
        key: String,
        /// Only delete when the key's current version matches VERSION
        #[arg(long, value_name = "VERSION")]
        if_version: Option<u64>,
    },
    /// Print changes to a key or a key prefix as they happen
    #[command(
        long_about = "Print changes to one key (--key) or to every key under a prefix \
                      (--prefix, default every key) as they happen. A prefix watch covers \
                      every shard of the cache. With --retained, the current values are \
                      printed first. Plain output starts with each change's resume token \
                      (`OFFSET` for --key, `SHARD:OFFSET` for a prefix watch).",
        after_long_help = "Examples:
  felixctl cache watch sessions
  felixctl cache watch sessions --key user-1
  felixctl cache watch sessions --key user-1 --from 12
  felixctl cache watch sessions --prefix user- --from 0:12,1:5
  felixctl cache watch sessions --prefix user- --retained --count 100"
    )]
    Watch {
        /// Cache name
        cache: String,
        /// Watch only this key
        #[arg(long, value_name = "KEY", conflicts_with = "prefix")]
        key: Option<String>,
        /// Watch keys starting with this prefix [default: every key]
        #[arg(long, value_name = "PREFIX")]
        prefix: Option<String>,
        /// Print each matching key's current value before live changes
        #[arg(long)]
        retained: bool,
        /// Resume at OFFSET (for --key) or SHARD:OFFSET[,...] (for a prefix watch)
        #[arg(long, value_name = "POSITION", conflicts_with = "retained")]
        from: Option<WatchFromArg>,
        /// Stop after this many changes
        #[arg(long, value_name = "N")]
        count: Option<u64>,
    },
    /// List caches in the namespace (control plane)
    #[command(
        long_about = "List the caches of the current tenant and namespace.",
        after_long_help = "Examples:
  felixctl cache ls
  felixctl cache ls -n payments"
    )]
    Ls,
    /// Show a cache's settings (control plane)
    #[command(
        long_about = "Show a cache's shard count, replication factor and consistency.",
        after_long_help = "Examples:
  felixctl cache info sessions"
    )]
    Info {
        /// Cache name
        cache: String,
    },
    /// Create a cache (control plane)
    #[command(
        long_about = "Create a cache in the current tenant and namespace. Creating one that \
                      already exists with the same settings succeeds; with different \
                      settings it is refused.",
        after_long_help = "Examples:
  felixctl cache create sessions
  felixctl cache create sessions --shards 4 --replication 3 --consistency quorum"
    )]
    Create(CacheCreateArgs),
    /// Change a cache's display name (control plane)
    #[command(
        long_about = "Change a cache's display name, the only setting that can change after \
                      creation, and print what changed.",
        after_long_help = "Examples:
  felixctl cache set sessions --display-name 'Login sessions'"
    )]
    Set {
        /// Cache name
        cache: String,
        /// New display name
        #[arg(long, value_name = "TEXT")]
        display_name: String,
    },
    /// Delete a cache and every key in it (control plane)
    #[command(
        long_about = "Delete a cache and every key in it. Asks first on a terminal; \
                      elsewhere it needs --yes.",
        after_long_help = "Examples:
  felixctl cache rm sessions
  felixctl cache rm sessions --yes"
    )]
    Rm {
        /// Cache name
        cache: String,
        #[command(flatten)]
        confirm: Confirm,
    },
}

#[derive(Debug, Args)]
pub(crate) struct CacheCreateArgs {
    /// Cache name
    pub(crate) cache: String,
    /// Display name [default: the cache name]
    #[arg(long, value_name = "TEXT")]
    pub(crate) display_name: Option<String>,
    /// Shards to split the keyspace across
    #[arg(long, value_name = "N", default_value_t = 1)]
    pub(crate) shards: u32,
    /// Brokers holding a copy of each shard, the leader included
    #[arg(long, value_name = "N", default_value_t = 1)]
    pub(crate) replication: u32,
    /// The level recorded for the cache. A write is acknowledged once it is
    /// committed at either level [default: quorum; the control plane
    /// decides]
    #[arg(long, value_enum, value_name = "LEVEL")]
    pub(crate) consistency: Option<ConsistencyArg>,
}
