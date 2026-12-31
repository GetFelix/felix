//! Checks on settings that are each fine alone and wrong together.

use anyhow::Result;

use super::BrokerConfig;

impl BrokerConfig {
    /// Settings that are each fine alone and wrong together.
    ///
    /// Every knob validates its own value where it is parsed. Nothing looked at
    /// *pairs*, which is where the confusing failures live — a setting that
    /// never takes effect, or one that produces output the other end will not
    /// accept. Neither shows up as an error at the time; both show up later as
    /// behaviour nobody configured (#416).
    ///
    /// Refusing at startup is the same choice the peer transport already makes
    /// for a shared port: a broker that will not do what its configuration says
    /// should say so while someone is watching.
    pub fn validate(&self) -> Result<()> {
        self.validate_with(true)
    }

    /// [`Self::validate`] for offline tools that read encryption root keys and
    /// a broker's local `tenant_keys` copy without contacting the control plane.
    pub(crate) fn validate_offline(&self) -> Result<()> {
        self.validate_with(false)
    }

    fn validate_with(&self, require_controlplane: bool) -> Result<()> {
        if self.event_batch_max_bytes > self.max_frame_bytes {
            anyhow::bail!(
                "event_batch_max_bytes ({}) exceeds max_frame_bytes ({}): this \
                 broker would send subscribers frames larger than it will itself \
                 accept, and a client applying the same limit drops them",
                self.event_batch_max_bytes,
                self.max_frame_bytes,
            );
        }
        if self.pub_conn_inflight_bytes > self.pub_inflight_bytes {
            anyhow::bail!(
                "pub_conn_inflight_bytes ({}) exceeds pub_inflight_bytes ({}): \
                 the per-connection limit can never be the one that applies, so \
                 one connection may take the whole broker-wide allowance",
                self.pub_conn_inflight_bytes,
                self.pub_inflight_bytes,
            );
        }
        if let Some(total) = self.pub_conn_total_inflight_bytes {
            if total < self.pub_conn_inflight_bytes {
                anyhow::bail!(
                    "pub_conn_total_inflight_bytes ({total}) is below \
                     pub_conn_inflight_bytes ({}): one identity on a connection \
                     could never use its own budget",
                    self.pub_conn_inflight_bytes,
                );
            }
            if total > self.pub_inflight_bytes {
                anyhow::bail!(
                    "pub_conn_total_inflight_bytes ({total}) exceeds pub_inflight_bytes \
                     ({}): the per-connection limit can never be the one that applies",
                    self.pub_inflight_bytes,
                );
            }
        }
        if let Some(total) = self.max_subscriptions_per_conn_total
            && total < self.max_subscriptions_per_conn
        {
            anyhow::bail!(
                "max_subscriptions_per_conn_total ({total}) is below \
                 max_subscriptions_per_conn ({}): one identity on a connection \
                 could never reach its own cap",
                self.max_subscriptions_per_conn,
            );
        }
        self.validate_pub_recv_windows()?;
        self.validate_io_runtime_covers_every_listener()?;
        self.validate_credential_can_outlive_itself()?;
        self.validate_peers_are_authenticated()?;
        self.validate_encryption_root()?;
        if require_controlplane {
            self.validate_encryption_has_a_control_plane()?;
        }
        self.client_tls.validate()?;
        super::tls::validate_controlplane_ca(
            self.controlplane_ca.as_deref(),
            self.controlplane_url.as_deref(),
        )?;
        super::tls::validate_controlplane_client_cert(
            self.controlplane_client_cert.as_ref(),
            self.controlplane_url.as_deref(),
        )?;
        Ok(())
    }

    /// Refuse a client-listener connection window that cannot hold one frame,
    /// or a stream window the connection window could never let it reach.
    ///
    /// A window smaller than a frame does not deadlock, since the broker
    /// returns credit as it reads. The stream window may be, so that one
    /// stopped stream cannot hold a whole connection's credit. A connection
    /// window that small would make every large frame wait on window updates.
    fn validate_pub_recv_windows(&self) -> Result<()> {
        let (conn, stream) = self.pub_recv_windows();
        let frame = self.max_frame_bytes as u64;
        if conn < frame {
            anyhow::bail!(
                "pub_conn_recv_window ({conn}) is smaller than max_frame_bytes \
                 ({frame}): one full-size frame would not fit in a connection's \
                 receive window"
            );
        }
        if stream > conn {
            anyhow::bail!(
                "pub_stream_recv_window ({stream}) exceeds pub_conn_recv_window \
                 ({conn}): a single stream can never reach its own window, because \
                 the connection's runs out first"
            );
        }
        Ok(())
    }

    /// Refuse to join a cluster without peer mTLS unless told to.
    ///
    /// The internal listener binds whenever this broker has a node id, and
    /// without mTLS anything that reaches it is a peer: it can forward writes
    /// and send `ReplicateRebuild`, which discards a follower's log. Keyed on
    /// membership rather than replication factor because the broker learns
    /// replication factors from the control plane after it is already
    /// listening, and an RF=1 cluster still forwards over this port.
    fn validate_peers_are_authenticated(&self) -> Result<()> {
        match &self.peer_transport {
            Some(peer) if peer.tls.is_none() && !peer.allow_unauthenticated => anyhow::bail!(
                "this broker joins a cluster (FELIX_NODE_ID is set) without peer mTLS:                  anything that can reach FELIX_INTERNAL_BIND could act as a broker and                  rewrite replicas. Set FELIX_INTERNAL_TLS_CERT, FELIX_INTERNAL_TLS_KEY                  and FELIX_INTERNAL_TLS_CA, or set FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true                  if the internal port is reachable from brokers only"
            ),
            _ => Ok(()),
        }
    }

    /// Refuse an I/O runtime pool too small for the listeners that will use it.
    ///
    /// An endpoint's driver is a single task, so two endpoints on one runtime
    /// share its one thread. `io_runtime_index` gives a server endpoint
    /// `sequence % (pool_len - 1)`, which for a pool of 2 is `% 1` -- every
    /// listener on the same thread, which is the single feeder that binding
    /// several listeners exists to escape.
    ///
    /// Each setting is fine alone. `FELIX_IO_RUNTIME_THREADS=1` isolates a
    /// driver; `FELIX_QUIC_LISTENERS=4` asks for four. Together they quietly
    /// collapse the four onto one, and the only symptom is throughput that does
    /// not improve -- which reads as the listeners being pointless rather than
    /// as a misconfiguration.
    ///
    /// Unset is not a conflict: the pool is derived from the listener count, so
    /// there is nothing to disagree with.
    fn validate_io_runtime_covers_every_listener(&self) -> Result<()> {
        let Some(configured) = self.io_runtime_threads else {
            return Ok(());
        };
        // Zero is the documented way to turn the pool off entirely and put
        // drivers back on the app runtime, where tokio spreads them. That is
        // the Linux default and not a conflict.
        if configured == 0 {
            return Ok(());
        }
        let needed = felix_transport::required_io_runtime_threads(self.server_endpoints());
        if configured < needed {
            anyhow::bail!(
                "FELIX_IO_RUNTIME_THREADS ({configured}) is too small for \
                 FELIX_QUIC_LISTENERS ({}): this broker binds {} server \
                 endpoints and every driver past the first would share a thread \
                 with another, which is the single feeder several listeners \
                 exist to escape. Use {needed}, or 0 to put drivers on the app \
                 runtime",
                self.quic_listeners,
                self.server_endpoints(),
            );
        }
        Ok(())
    }

    /// Refuse conflicting or incomplete encryption root key settings.
    fn validate_encryption_root(&self) -> Result<()> {
        if self.encryption_root_key_file.is_some() && self.encryption_transit.is_some() {
            anyhow::bail!(
                "FELIX_ENCRYPTION_ROOT_KEY_FILE and FELIX_ENCRYPTION_TRANSIT_ADDR are both set: \
                 the root key is held in one place"
            );
        }
        if !self.encryption_previous_root_key_files.is_empty() && !self.encrypts() {
            anyhow::bail!(
                "FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES is set without a current root key: \
                 set FELIX_ENCRYPTION_ROOT_KEY_FILE or FELIX_ENCRYPTION_TRANSIT_ADDR to the \
                 root the earlier ones are being replaced by"
            );
        }
        Ok(())
    }

    /// A root key opens the tenant keys the control plane stores; with no
    /// control plane there are none to open.
    fn validate_encryption_has_a_control_plane(&self) -> Result<()> {
        if self.encrypts() && self.controlplane_url.is_none() {
            anyhow::bail!(
                "an encryption root key is set but FELIX_CONTROLPLANE_URL is not: \
                 the tenant encryption keys the root key opens are stored in the control \
                 plane, so without one no shard would ever be encrypted"
            );
        }
        Ok(())
    }

    /// A broker that encrypts durable data must register as a node, so the
    /// control plane can ask what keys its keyrings are wrapped to before a
    /// tenant key is retired. Takes `durable_storage` because that comes from
    /// `FELIX_DURABLE_STORAGE_DIR`, not from this config; without it a root
    /// key encrypts nothing and needs no node id.
    pub(crate) fn validate_encryption_has_a_node_id(&self, durable_storage: bool) -> Result<()> {
        if durable_storage && self.encrypts() && self.membership.is_none() {
            anyhow::bail!(
                "an encryption root key is set but FELIX_NODE_ID is not: a tenant key can be \
                 retired only once every node reports which keys its keyrings are wrapped to, \
                 and a broker reports as a registered node. Set FELIX_NODE_ID, with \
                 FELIX_NODE_ADVERTISE_ADDR and a node credential (FELIX_NODE_TOKEN or \
                 FELIX_NODE_TOKEN_FILE)"
            );
        }
        Ok(())
    }

    /// Refuse a credential that will expire with nothing able to renew it.
    ///
    /// The broker's control-plane calls all read one token, and the heartbeat is
    /// among them -- and the heartbeat *is* the lease renewal. So an expired
    /// credential is not a degraded broker, it is one that stops serving the
    /// shards it led once the lease lapses. That is the correct, safe outcome;
    /// what is not correct is finding out about it an hour into a deployment
    /// nobody touched.
    ///
    /// Two things can keep a token alive: the refresh loop
    /// (`FELIX_NODE_REFRESH_TOKEN_FILE`), or something outside the broker
    /// rewriting `FELIX_NODE_TOKEN_FILE`, which is re-read. With neither, and a
    /// token that says when it expires, the outage is already scheduled.
    ///
    /// A token passed by value is not a seam anything can write, which is why
    /// the file is what counts rather than merely having a token.
    fn validate_credential_can_outlive_itself(&self) -> Result<()> {
        if self.membership.is_none() {
            // Not joining a cluster: no heartbeat, no lease, nothing to lose.
            return Ok(());
        }
        if self.node_refresh_token_file.is_some() || self.node_token_file.is_some() {
            return Ok(());
        }
        // Only a token that says when it expires. One this broker cannot read
        // the claims of is someone else's format, and guessing is worse than
        // letting it run.
        let Some(expires_at) = crate::cluster::credential::read_claims(&self.controlplane_token)
            .map(|claims| claims.exp)
        else {
            return Ok(());
        };
        anyhow::bail!(
            "the node credential expires (exp {expires_at}) and nothing can renew it: \
             FELIX_NODE_TOKEN was passed by value, and neither \
             FELIX_NODE_REFRESH_TOKEN_FILE nor FELIX_NODE_TOKEN_FILE is set. The \
             heartbeat carries this token and the heartbeat is the lease renewal, so \
             when it expires this broker stops serving the shards it leads. Set \
             FELIX_NODE_REFRESH_TOKEN_FILE to refresh it, or write the token to \
             FELIX_NODE_TOKEN_FILE and have whatever mints it rewrite that path -- \
             the broker re-reads it.",
        );
    }
}
