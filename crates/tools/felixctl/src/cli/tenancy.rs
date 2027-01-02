//! Tenant and namespace commands.

use clap::Subcommand;

use super::root::Confirm;

#[derive(Debug, Subcommand)]
pub(crate) enum TenantCommand {
    /// List tenants
    #[command(
        long_about = "List every tenant.",
        after_long_help = "Examples:
  felixctl tenant ls
  felixctl tenant ls --json"
    )]
    Ls,
    /// Show one tenant
    #[command(
        long_about = "Show one tenant. Exits with status 5 when it does not exist.",
        after_long_help = "Examples:
  felixctl tenant info t1"
    )]
    Info {
        // Its own id: one named `tenant` would replace the global --tenant here.
        /// Tenant id
        #[arg(id = "tenant_id", value_name = "TENANT")]
        tenant: String,
    },
    /// Create a tenant
    #[command(
        long_about = "Create a tenant. One that already exists is refused.",
        after_long_help = "Examples:
  felixctl tenant create acme
  felixctl tenant create acme --display-name 'Acme Corp'"
    )]
    Create {
        /// Tenant id
        #[arg(id = "tenant_id", value_name = "TENANT")]
        tenant: String,
        /// Display name [default: the tenant id]
        #[arg(long, value_name = "TEXT")]
        display_name: Option<String>,
    },
    /// Delete a tenant
    #[command(
        long_about = "Delete a tenant with everything in it: namespaces, streams, caches, \
                      signing keys and RBAC rules. Asks first on a terminal; elsewhere it \
                      needs --yes.",
        after_long_help = "Examples:
  felixctl tenant rm acme
  felixctl tenant rm acme --yes"
    )]
    Rm {
        /// Tenant id
        #[arg(id = "tenant_id", value_name = "TENANT")]
        tenant: String,
        #[command(flatten)]
        confirm: Confirm,
    },
    /// Show or change tenant storage quotas and the cluster default limit
    #[command(
        long_about = "Inspect tenant storage usage and manage tenant or cluster-default storage \
                      limits.",
        after_long_help = "Examples:
  felixctl tenant storage show acme
  felixctl tenant storage set acme 107374182400
  felixctl tenant storage set acme --unlimited
  felixctl tenant storage clear acme
  felixctl tenant storage default-set 107374182400"
    )]
    Storage {
        #[command(subcommand)]
        command: TenantStorageCommand,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum TenantStorageCommand {
    /// Show a tenant's storage usage, settled state, kept-copy bytes, and limits
    #[command(
        long_about = "Show a tenant's counted storage bytes, settled state, kept-copy bytes, \
                      effective limit, and per-namespace usage and limits.",
        after_long_help = "Examples:
  felixctl tenant storage show acme
  felixctl tenant storage show --json"
    )]
    Show {
        /// Tenant id [default: the current context's tenant]
        #[arg(id = "tenant_id", value_name = "TENANT")]
        tenant: Option<String>,
    },
    /// Set a tenant's storage limit in bytes, or mark it unlimited
    #[command(
        long_about = "Set a tenant's durable storage byte limit or exempt the tenant from the \
                      cluster default limit with --unlimited. Requires the storage_quotas fleet \
                      feature to be finalized.",
        after_long_help = "Examples:
  felixctl tenant storage set acme 107374182400
  felixctl tenant storage set acme --unlimited"
    )]
    Set {
        /// Tenant id
        #[arg(id = "tenant_id", value_name = "TENANT")]
        tenant: String,
        /// Byte ceiling across all durable shard copies of the tenant
        #[arg(
            value_name = "BYTES",
            required_unless_present = "unlimited",
            conflicts_with = "unlimited"
        )]
        bytes: Option<u64>,
        /// Exempt this tenant from the cluster default storage limit
        #[arg(long)]
        unlimited: bool,
    },
    /// Clear a tenant's storage limit override (falls back to the cluster default)
    #[command(
        long_about = "Clear a tenant's explicit storage limit override so it falls back to the \
                      cluster default storage limit.",
        after_long_help = "Examples:
  felixctl tenant storage clear acme"
    )]
    Clear {
        /// Tenant id
        #[arg(id = "tenant_id", value_name = "TENANT")]
        tenant: String,
    },
    /// Show the cluster-wide default storage limit
    #[command(
        long_about = "Show the cluster-wide default storage limit applied to tenants without an \
                      explicit override.",
        after_long_help = "Examples:
  felixctl tenant storage default-show
  felixctl tenant storage default-show --json"
    )]
    DefaultShow,
    /// Set the cluster-wide default storage limit for tenants without an override
    #[command(
        long_about = "Set the cluster-wide default storage limit in bytes applied to every tenant \
                      that does not have its own override. Requires the storage_quotas fleet \
                      feature to be finalized.",
        after_long_help = "Examples:
  felixctl tenant storage default-set 107374182400"
    )]
    DefaultSet {
        /// Byte ceiling applied to tenants without their own override
        #[arg(value_name = "BYTES")]
        bytes: u64,
    },
    /// Clear the cluster-wide default storage limit
    #[command(
        long_about = "Clear the cluster-wide default storage limit so tenants without an explicit \
                      override have no cluster default ceiling.",
        after_long_help = "Examples:
  felixctl tenant storage default-clear"
    )]
    DefaultClear,
}

#[derive(Debug, Subcommand)]
pub(crate) enum NamespaceCommand {
    /// List namespaces in the tenant
    #[command(
        long_about = "List the namespaces of the current tenant.",
        after_long_help = "Examples:
  felixctl namespace ls
  felixctl namespace ls --tenant acme"
    )]
    Ls,
    /// Show one namespace
    #[command(
        long_about = "Show one namespace of the current tenant.",
        after_long_help = "Examples:
  felixctl namespace info default"
    )]
    Info {
        // Its own id: one named `namespace` would replace the global --namespace.
        /// Namespace name
        #[arg(id = "namespace_name", value_name = "NAMESPACE")]
        namespace: String,
    },
    /// Create a namespace
    #[command(
        long_about = "Create a namespace in the current tenant. One that already exists is \
                      refused.",
        after_long_help = "Examples:
  felixctl namespace create payments
  felixctl namespace create payments --display-name Payments"
    )]
    Create {
        /// Namespace name
        #[arg(id = "namespace_name", value_name = "NAMESPACE")]
        namespace: String,
        /// Display name [default: the namespace name]
        #[arg(long, value_name = "TEXT")]
        display_name: Option<String>,
    },
    /// Delete a namespace
    #[command(
        long_about = "Delete a namespace of the current tenant, its streams and caches \
                      included. Asks first on a terminal; elsewhere it needs --yes.",
        after_long_help = "Examples:
  felixctl namespace rm payments
  felixctl namespace rm payments --yes"
    )]
    Rm {
        /// Namespace name
        #[arg(id = "namespace_name", value_name = "NAMESPACE")]
        namespace: String,
        #[command(flatten)]
        confirm: Confirm,
    },
    /// Show or change a namespace's storage quota
    #[command(
        long_about = "Inspect namespace storage usage and manage per-namespace storage limits.",
        after_long_help = "Examples:
  felixctl namespace storage show payments
  felixctl namespace storage set payments 53687091200
  felixctl namespace storage clear payments"
    )]
    Storage {
        #[command(subcommand)]
        command: NamespaceStorageCommand,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum NamespaceStorageCommand {
    /// Show a namespace's storage usage and configured limit
    #[command(
        long_about = "Show a namespace's counted storage bytes and configured storage limit \
                      within the current tenant.",
        after_long_help = "Examples:
  felixctl namespace storage show payments
  felixctl namespace storage show payments --tenant acme --json"
    )]
    Show {
        /// Namespace name
        #[arg(id = "namespace_name", value_name = "NAMESPACE")]
        namespace: String,
    },
    /// Set a namespace's storage limit in bytes
    #[command(
        long_about = "Set a namespace's durable storage byte limit within the current tenant. \
                      Requires the storage_quotas fleet feature to be finalized.",
        after_long_help = "Examples:
  felixctl namespace storage set payments 53687091200
  felixctl namespace storage set payments 53687091200 --tenant acme"
    )]
    Set {
        /// Namespace name
        #[arg(id = "namespace_name", value_name = "NAMESPACE")]
        namespace: String,
        /// Byte ceiling across all durable shard copies in this namespace
        #[arg(value_name = "BYTES")]
        bytes: u64,
    },
    /// Clear a namespace's storage limit
    #[command(
        long_about = "Clear a namespace's explicit storage limit within the current tenant.",
        after_long_help = "Examples:
  felixctl namespace storage clear payments
  felixctl namespace storage clear payments --tenant acme"
    )]
    Clear {
        /// Namespace name
        #[arg(id = "namespace_name", value_name = "NAMESPACE")]
        namespace: String,
    },
}
