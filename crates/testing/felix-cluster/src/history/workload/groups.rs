//! The consumer-group clients: each polls one group of a list, then acks,
//! nacks, extends or lets lapse every record it was handed, recording what it
//! saw for the group rules (`checker::groups`).
//!
//! A poll goes to a random broker and only an answered one is recorded, so a
//! refusal by a broker that does not lead the shard costs nothing. A settle
//! goes back to the broker that served the poll, which may have lost the
//! shard since.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Result, anyhow};
use felix_client::{BrokerError, Connection, GroupPollOptions, NotLeaderError, RetryClass};
use felix_wire::{GroupClaims, GroupRecord};

use super::{CONNECT_TIMEOUT, Workload};
use crate::client;
use crate::history::group::{
    ClaimTerms, Delivered, Drained, GroupAction, GroupName, GroupOp, GroupOutcome, Settle,
};
use crate::history::rng::Rng;

/// Every list has one group of this name.
const GROUP: &str = "history-group";

/// How long a claim stands, short enough that claims lapse inside a run.
const VISIBILITY: Duration = Duration::from_secs(3);

/// Spare margin on the safe side for rule 26. The brokers share one monotonic
/// clock and a restored durable claim gets its full visibility back, so the
/// rule needs none of it.
const CLOCK_SLACK: Duration = Duration::from_millis(500);

/// Records one poll takes.
const POLL_MAX: u32 = 3;

/// Rounds a client makes over one connection before opening another.
const ROUNDS_PER_CONNECTION: u32 = 20;

/// Rounds the drain makes before it calls a group stuck.
const DRAIN_ROUNDS: u32 = 120;

/// The process number the drain records under.
const DRAIN_PROCESS: usize = 10_000;

impl Workload {
    /// How the groups hold their claims, as the history records it.
    pub(in crate::history) fn claim_terms(&self, claims: GroupClaims) -> ClaimTerms {
        ClaimTerms {
            durable: claims == GroupClaims::Durable,
            visibility: VISIBILITY.as_nanos() as u64,
            slack: CLOCK_SLACK.as_nanos() as u64,
        }
    }

    /// Set every list's group to `claims`, through whichever broker leads it.
    pub(in crate::history) async fn configure_groups(&self, claims: GroupClaims) -> Result<()> {
        for list in &self.lists {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
            loop {
                let mut last = anyhow!("no broker");
                for addr in self.addrs() {
                    match self.configure_group(addr, list, claims).await {
                        Ok(()) => {
                            self.recorder_claims(list, claims);
                            break;
                        }
                        Err(err) => last = err,
                    }
                }
                if self.group_claims_recorded(list) {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(last.context(format!("configure the group of {list}")));
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        Ok(())
    }

    async fn configure_group(
        &self,
        addr: SocketAddr,
        list: &str,
        claims: GroupClaims,
    ) -> Result<()> {
        let conn = tokio::time::timeout(
            CONNECT_TIMEOUT,
            client::connect(addr, &self.tenant_id, &self.operator_token),
        )
        .await
        .map_err(|_| anyhow!("connecting timed out"))??;
        let set = tokio::time::timeout(
            self.op_timeout,
            conn.group_configure(&self.tenant_id, &self.namespace, list, 0, GROUP, claims),
        )
        .await
        .map_err(|_| anyhow!("no answer in time"))??;
        if set != claims {
            return Err(anyhow!("the group holds its claims as {set:?}"));
        }
        Ok(())
    }

    /// Run one group client until [`Self::stop`].
    pub(in crate::history) async fn run_group_client(
        self: std::sync::Arc<Self>,
        process: usize,
        mut rng: Rng,
    ) {
        let mut hint: Option<SocketAddr> = None;
        while !self.stopped() {
            let addrs = self.addrs();
            let addr = hint
                .take()
                .unwrap_or_else(|| addrs[rng.below(addrs.len() as u64) as usize]);
            let connected = tokio::time::timeout(
                CONNECT_TIMEOUT,
                client::connect(addr, &self.tenant_id, &self.token),
            )
            .await;
            let Ok(Ok(conn)) = connected else {
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            };
            for _ in 0..ROUNDS_PER_CONNECTION {
                if self.stopped() {
                    break;
                }
                let list = self.lists[rng.below(self.lists.len() as u64) as usize].clone();
                match self.group_round(&conn, process, &list, &mut rng).await {
                    Ok(()) => {}
                    Err(err) => {
                        hint = leader_hint(&err);
                        break;
                    }
                }
                let think = rng.between(Duration::from_millis(5), Duration::from_millis(60));
                tokio::time::sleep(think).await;
            }
        }
    }

    /// Poll once, then settle each record handed out. An error means the poll
    /// was not answered.
    async fn group_round(
        &self,
        conn: &Connection,
        process: usize,
        list: &str,
        rng: &mut Rng,
    ) -> Result<()> {
        let records = self.poll(conn, process, list, POLL_MAX).await?;
        for record in &records {
            match rng.below(100) {
                0..60 => self.ack(conn, process, list, record.offset).await,
                60..75 => self.nack(conn, process, list, record).await,
                75..90 => {
                    self.extend(conn, process, list, record).await;
                    self.ack(conn, process, list, record.offset).await;
                }
                // Left to lapse.
                _ => {}
            }
        }
        Ok(())
    }

    async fn poll(
        &self,
        conn: &Connection,
        process: usize,
        list: &str,
        max: u32,
    ) -> Result<Vec<GroupRecord>> {
        let options = GroupPollOptions {
            visibility: Some(VISIBILITY),
            ..GroupPollOptions::default()
        };
        let invoke = self.now();
        let polled = tokio::time::timeout(
            self.op_timeout,
            conn.group_poll_with(
                &self.tenant_id,
                &self.namespace,
                list,
                0,
                GROUP,
                max,
                &options,
            ),
        )
        .await
        .map_err(|_| anyhow!("no answer in time"))??;
        let delivered = polled
            .iter()
            .map(|record| Delivered {
                offset: record.offset,
                attempts: record.attempts,
                term: record.term,
            })
            .collect();
        self.record_group(process, invoke, list, GroupAction::Poll { delivered });
        Ok(polled)
    }

    async fn ack(&self, conn: &Connection, process: usize, list: &str, offset: u64) {
        let invoke = self.now();
        let acked = tokio::time::timeout(
            self.op_timeout,
            conn.group_ack(&self.tenant_id, &self.namespace, list, 0, GROUP, offset),
        )
        .await;
        self.record_settle(process, invoke, list, offset, Settle::Ack, acked);
    }

    async fn nack(&self, conn: &Connection, process: usize, list: &str, record: &GroupRecord) {
        let invoke = self.now();
        let nacked = tokio::time::timeout(
            self.op_timeout,
            conn.group_nack(&self.tenant_id, &self.namespace, list, 0, GROUP, record),
        )
        .await;
        self.record_settle(process, invoke, list, record.offset, Settle::Nack, nacked);
    }

    async fn extend(&self, conn: &Connection, process: usize, list: &str, record: &GroupRecord) {
        let invoke = self.now();
        let extended = tokio::time::timeout(
            self.op_timeout,
            conn.group_extend(
                &self.tenant_id,
                &self.namespace,
                list,
                0,
                GROUP,
                record,
                VISIBILITY,
            ),
        )
        .await
        .map(|result| result.map(|_| ()));
        self.record_settle(
            process,
            invoke,
            list,
            record.offset,
            Settle::Extend,
            extended,
        );
    }

    fn record_settle(
        &self,
        process: usize,
        invoke: u64,
        list: &str,
        offset: u64,
        settle: Settle,
        result: Result<Result<()>, tokio::time::error::Elapsed>,
    ) {
        let outcome = match result {
            Ok(Ok(())) => GroupOutcome::Ok,
            // The broker said it wrote nothing.
            Ok(Err(err)) if refused(&err) => GroupOutcome::Fail,
            _ => GroupOutcome::Info,
        };
        let action = GroupAction::Settle {
            offset,
            settle,
            outcome,
        };
        self.record_group(process, invoke, list, action);
    }

    /// After the heal and with the writers stopped: poll each list's group
    /// until it answers nothing, acking what it hands out, then read what it
    /// holds and what it dead-lettered. A group that does not drain is an
    /// error: it would otherwise skip the no-loss rule.
    pub(in crate::history) async fn drain_groups(&self, claims: GroupClaims) -> Result<()> {
        for list in self.lists.clone() {
            let drained = self.drain_group(&list, claims).await?;
            self.record_drained(&list, drained);
        }
        Ok(())
    }

    async fn drain_group(&self, list: &str, claims: GroupClaims) -> Result<Drained> {
        // What each broker last said, so a stuck group says why.
        let mut last: std::collections::BTreeMap<SocketAddr, String> = Default::default();
        let started = std::time::Instant::now();
        for _ in 0..DRAIN_ROUNDS {
            tokio::time::sleep(Duration::from_millis(250)).await;
            for addr in self.addrs() {
                let Ok(Ok(conn)) = tokio::time::timeout(
                    CONNECT_TIMEOUT,
                    client::connect(addr, &self.tenant_id, &self.token),
                )
                .await
                else {
                    continue;
                };
                let records = match self.poll(&conn, DRAIN_PROCESS, list, 50).await {
                    Ok(records) => records,
                    Err(err) => {
                        last.insert(addr, format!("poll: {err:#}"));
                        continue;
                    }
                };
                for record in &records {
                    self.ack(&conn, DRAIN_PROCESS, list, record.offset).await;
                }
                if !records.is_empty() {
                    break;
                }
                match self.settled_group(addr, list, claims).await? {
                    Ok(drained) => {
                        eprintln!(
                            "group {list} settled {:.1}s after the heal",
                            started.elapsed().as_secs_f64()
                        );
                        return Ok(drained);
                    }
                    Err(why) => {
                        last.insert(addr, format!("empty poll, then {why}"));
                    }
                }
            }
        }
        Err(anyhow!(
            "the group of {list} did not drain within {DRAIN_ROUNDS} rounds; per broker: {last:?}"
        ))
    }

    /// What the leader at `addr` says the group holds, once nothing is handed
    /// out or owed; otherwise why it is not settled. Describing a group and
    /// listing its dead letters are consumer actions, so this uses the
    /// consumer's credential.
    async fn settled_group(
        &self,
        addr: SocketAddr,
        list: &str,
        claims: GroupClaims,
    ) -> Result<std::result::Result<Drained, String>> {
        let conn = tokio::time::timeout(
            CONNECT_TIMEOUT,
            client::connect(addr, &self.tenant_id, &self.token),
        )
        .await;
        let Ok(Ok(conn)) = conn else {
            return Ok(Err("the connection failed".into()));
        };
        let info = tokio::time::timeout(
            self.op_timeout,
            conn.group_describe(&self.tenant_id, &self.namespace, list, 0, GROUP),
        )
        .await;
        let info = match info {
            Ok(Ok(info)) => info,
            Ok(Err(err)) => return Ok(Err(format!("describe: {err:#}"))),
            Err(_) => return Ok(Err("describe timed out".into())),
        };
        if info.claims != claims {
            return Err(anyhow!(
                "the group of {list} holds its claims as {:?}, not {claims:?}",
                info.claims
            ));
        }
        if info.in_flight > 0 || info.owed > 0 {
            return Ok(Err(format!(
                "{} in flight, {} owed",
                info.in_flight, info.owed
            )));
        }
        let dead = tokio::time::timeout(
            self.op_timeout,
            conn.group_dead_letters(&self.tenant_id, &self.namespace, list, 0, GROUP),
        )
        .await;
        match dead {
            Ok(Ok(dead)) => Ok(Ok(Drained {
                dead_letters: dead.into_iter().collect(),
                trimmed_below: 0,
            })),
            Ok(Err(err)) => Ok(Err(format!("dead letters: {err:#}"))),
            Err(_) => Ok(Err("dead letters timed out".into())),
        }
    }

    fn record_group(&self, process: usize, invoke: u64, list: &str, action: GroupAction) {
        let op = GroupOp {
            process,
            invoke,
            complete: self.now(),
            group: name(list),
            action,
        };
        self.recorder
            .group_ops
            .lock()
            .expect("history lock")
            .push(op);
    }

    fn record_drained(&self, list: &str, drained: Drained) {
        self.recorder
            .group_drained
            .lock()
            .expect("history lock")
            .insert(name(list), drained);
    }

    fn recorder_claims(&self, list: &str, claims: GroupClaims) {
        self.recorder
            .group_claims
            .lock()
            .expect("history lock")
            .insert(name(list), self.claim_terms(claims));
    }

    fn group_claims_recorded(&self, list: &str) -> bool {
        self.recorder
            .group_claims
            .lock()
            .expect("history lock")
            .contains_key(&name(list))
    }
}

fn name(list: &str) -> GroupName {
    GroupName {
        list: list.to_string(),
        group: GROUP.to_string(),
    }
}

/// Whether the broker refused the call, which means it wrote nothing. An
/// error with no broker answer, such as a lost connection, may have landed.
fn refused(err: &anyhow::Error) -> bool {
    err.downcast_ref::<BrokerError>()
        .is_some_and(|broker| broker.retry != RetryClass::OutcomeUnknown)
}

/// Where the broker that refused a poll says the shard's leader is.
fn leader_hint(err: &anyhow::Error) -> Option<SocketAddr> {
    err.downcast_ref::<NotLeaderError>()?
        .addr
        .as_deref()?
        .parse()
        .ok()
}
