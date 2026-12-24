//! One read, and what the broker answered.

use std::time::Duration;

use felix_client::{
    BrokerError, Connection, CursorErrorReason, NotLeaderError, StartPosition, SubscribeCursorError,
};
use felix_cluster::Cluster;

use crate::STREAM;

#[derive(Clone, Debug)]
pub(crate) enum Answer {
    /// Offsets and payloads; a resume reports its first record only.
    Served(Vec<(u64, String)>),
    TooOld(u64),
    Redirect(String),
    Refused(String),
    Failed(String),
    Silent,
}

impl Answer {
    pub(crate) fn of_error(err: &anyhow::Error) -> Self {
        if let Some(cursor) = err.downcast_ref::<SubscribeCursorError>() {
            return match cursor.reason {
                CursorErrorReason::TooOld => Self::TooOld(cursor.available),
                _ => Self::Refused(format!("in_future, tail {}", cursor.available)),
            };
        }
        if let Some(moved) = err.downcast_ref::<NotLeaderError>() {
            return Self::Redirect(moved.node_id.clone());
        }
        if let Some(broker) = err.downcast_ref::<BrokerError>() {
            return Self::Refused(format!(
                "{:?}/{}",
                broker.code,
                broker.reason().unwrap_or("-")
            ));
        }
        Self::Failed(format!("{err:#}"))
    }

    /// Whether any record served is below `floor`.
    pub(crate) fn below(&self, floor: u64) -> bool {
        matches!(self, Self::Served(records) if records.iter().any(|(o, _)| *o < floor))
    }

    /// The answer without the records themselves.
    pub(crate) fn short(&self) -> String {
        match self {
            Self::Served(records) => match (records.first(), records.last()) {
                (Some(first), Some(last)) => {
                    format!("served {} records {}..={}", records.len(), first.0, last.0)
                }
                _ => "served an empty page".to_string(),
            },
            Self::TooOld(oldest) => format!("too_old, oldest {oldest}"),
            Self::Redirect(node) => format!("redirect to {node}"),
            Self::Refused(why) => format!("refused {why}"),
            Self::Failed(why) => format!("failed: {why}"),
            Self::Silent => "no answer".to_string(),
        }
    }
}

/// A history page from `from`, asked of the broker `conn` is connected to.
pub(crate) async fn page(
    cluster_id: &(String, String),
    conn: &Connection,
    from: u64,
    bound: Duration,
) -> Answer {
    let (tenant, namespace) = cluster_id;
    let read = conn.read(tenant, namespace, STREAM, 0, from, None, 64);
    match tokio::time::timeout(bound, read).await {
        Err(_) => Answer::Silent,
        Ok(Err(err)) => Answer::of_error(&err),
        Ok(Ok(page)) => Answer::Served(
            page.records
                .iter()
                .map(|r| (r.offset, String::from_utf8_lossy(&r.payload).into_owned()))
                .collect(),
        ),
    }
}

/// A resume at `from` on the broker `conn` is connected to, up to its first
/// record.
pub(crate) async fn resume(
    cluster_id: &(String, String),
    conn: &Connection,
    from: u64,
    bound: Duration,
) -> Answer {
    let (tenant, namespace) = cluster_id;
    let read = async {
        let mut subscription = conn
            .subscribe_from(tenant, namespace, STREAM, Some(StartPosition::Offset(from)))
            .await?;
        anyhow::Ok(match subscription.next_event().await? {
            Some(event) => Answer::Served(vec![(
                event.offset.unwrap_or(u64::MAX),
                String::from_utf8_lossy(&event.payload).into_owned(),
            )]),
            None => Answer::Refused(format!(
                "ended, shard moved: {}",
                subscription.shard_moved().is_some()
            )),
        })
    };
    match tokio::time::timeout(bound, read).await {
        Err(_) => Answer::Silent,
        Ok(Err(err)) => Answer::of_error(&err),
        Ok(Ok(answer)) => answer,
    }
}

pub(crate) fn ids(cluster: &Cluster) -> (String, String) {
    (cluster.tenant_id.clone(), cluster.namespace.clone())
}
