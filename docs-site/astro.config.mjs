import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import mermaid from 'astro-mermaid';
import { prefixBaseLinks } from './plugins/prefix-base-links.mjs';

// The stable docs build at '/'; the next release's docs build with
// DOCS_BASE=/next/ (see scripts/build-docs-versions.sh).
const base = process.env.DOCS_BASE || '/';
const isNext = base !== '/';

export default defineConfig({
  site: 'https://docs.getfelix.dev',
  base,
  // Only the stable root carries the old-URL redirect.
  redirects: isNext
    ? {}
    : {
        '/features/real-network-performance': '/features/v060-performance/',
        '/features/security': '/security/',
      },
  integrations: [
    prefixBaseLinks({ base }),
    mermaid({ autoTheme: true, enableLog: false }),
    starlight({
      // Fonts are self-hosted via @fontsource so the site has no runtime
      // dependency on Google Fonts, and so first paint is not gated on a
      // third-party connection. Inter for UI/prose, JetBrains Mono for the
      // 1710 code fences. Order matters: these must land before custom.css,
      // which is what actually points `--sl-font`/`--sl-font-mono` at them.
      //
      // Layout is tuned for code- and table-heavy technical docs; see the
      // custom.css header for why Starlight's defaults do not fit this content.
      customCss: [
        '@fontsource-variable/inter',
        '@fontsource-variable/jetbrains-mono',
        // Only the one weight/style the site title uses, so this costs a single
        // small file rather than the whole family.
        '@fontsource/lobster-two/700-italic.css',
        './src/styles/custom.css',
      ],
      title: 'Felix',
      ...(isNext && {
        head: [{ tag: 'meta', attrs: { name: 'robots', content: 'noindex' } }],
        routeMiddleware: './src/next-banner.ts',
      }),
      description: 'A QUIC-based clustered log serving stream, cache and queue semantics, built for high-fanout delivery, predictable tail latency and strict slow-consumer isolation.',
      // The header renders the logo at ~32px. The full logo — ringed badge, whole
      // cat, and the "Felix" script inside it — carries far too much detail to
      // survive that, and the script is redundant anyway because the site title
      // renders as text right beside it. `logo-mark.png` is a derived mark: the
      // cat's head alone, in the same circular badge, so it stays recognisably
      // the Felix logo while actually reading at header size. The full logo is
      // still used for the landing-page hero, where it has room.
      logo: {
        src: './src/assets/logo-mark.png',
        alt: 'Felix',
      },
      favicon: '/logo.png',
      social: [
        {
          icon: 'github',
          label: 'GitHub',
          href: 'https://github.com/GetFelix/felix',
        },
      ],
      editLink: {
        baseUrl: 'https://github.com/GetFelix/felix/edit/main/docs-site/',
      },
      lastUpdated: true,
      sidebar: [
        { label: 'Home', slug: 'index' },
        {
          label: 'Getting Started',
          items: [
            { label: 'Why Felix?', slug: 'getting-started/why-felix' },
            { label: 'Overview', slug: 'getting-started/overview' },
            { label: 'What Felix Is For', slug: 'getting-started/what-felix-is-for' },
            { label: 'Quickstart', slug: 'getting-started/quickstart' },
            { label: 'See failover on your laptop', slug: 'getting-started/failover-on-your-laptop' },
            { label: 'Installation', slug: 'getting-started/installation' },
            { label: 'felixctl', slug: 'getting-started/felixctl' },
            { label: 'Mission Control UI', slug: 'getting-started/mission-control' },
            { label: 'Docker or Podman', slug: 'getting-started/containers' },
          ],
        },
        {
          label: 'Tutorials',
          items: [
            { label: 'Overview', slug: 'tutorials/overview' },
            { label: 'Your First Stream', slug: 'tutorials/first-stream' },
            { label: 'A Work Queue', slug: 'tutorials/work-queue' },
            { label: 'Cache, Leases and Watches', slug: 'tutorials/cache-leases-watches' },
            { label: 'Build an App', slug: 'tutorials/build-an-app' },
          ],
        },
        {
          label: 'Security',
          items: [
            { label: 'Overview', slug: 'security' },
            { label: 'Threat Model', slug: 'security/threat-model' },
            { label: 'Hardening a Deployment', slug: 'security/hardening' },
            { label: 'Authentication and RBAC', slug: 'security/authentication' },
            { label: 'Audit Log', slug: 'security/audit-log' },
            { label: 'Reproduce a Release', slug: 'security/reproducible-builds' },
            { label: 'Reporting a Vulnerability', slug: 'security/reporting' },
          ],
        },
        {
          label: 'Use Cases',
          collapsed: true,
          items: [
            { label: 'Overview', slug: 'use-cases/overview' },
            { label: 'Config and Feature Flags', slug: 'use-cases/config-and-feature-flags' },
            { label: 'Live Updates at High Fanout', slug: 'use-cases/live-fanout' },
            { label: 'Browsers and Mobile Clients', slug: 'use-cases/browser-realtime' },
            { label: 'Leases, Locks and Idempotency', slug: 'use-cases/leases-and-locks' },
            { label: 'Rate Limits and Counters', slug: 'use-cases/rate-limits-and-counters' },
            { label: 'Work Queues', slug: 'use-cases/work-queues' },
            { label: 'Events and State Together', slug: 'use-cases/event-and-state' },
            { label: 'Audit Logs and Replay', slug: 'use-cases/event-log-and-replay' },
            { label: 'Coming from Kafka', slug: 'use-cases/kafka-migration' },
            { label: 'Coming from NATS', slug: 'use-cases/nats-migration' },
            { label: 'Multi-tenant SaaS', slug: 'use-cases/multi-tenant-saas' },
            { label: 'Data Residency', slug: 'use-cases/data-residency' },
          ],
        },
        {
          label: 'Demos',
          collapsed: true,
          items: [
            { label: 'Overview', slug: 'demos/overview' },
            { label: 'Cross-broker Publishing', slug: 'demos/cross-broker-cluster' },
            { label: 'Slow-consumer Isolation', slug: 'demos/slow-consumer-isolation' },
            { label: 'Local State Divergence', slug: 'demos/state-divergence' },
            { label: 'Queue Semantics', slug: 'demos/queue-semantics' },
            { label: 'Leader vs Quorum', slug: 'demos/cluster-consistency' },
            { label: 'Notifications', slug: 'demos/notifications' },
            { label: 'Orders Pipeline', slug: 'demos/orders' },
          ],
        },
        {
          label: 'Architecture',
          collapsed: true,
          items: [
            { label: 'Felix in Ten Minutes', slug: 'architecture/overview' },
            { label: 'An Architecture Tour', slug: 'architecture/tour' },
            { label: 'System Design', slug: 'architecture/system-design' },
            { label: 'Components', slug: 'architecture/components' },
            { label: 'Wire Protocol', slug: 'architecture/wire-protocol' },
            { label: 'Durable Storage', slug: 'architecture/durable-storage' },
            { label: 'Durable Segment Format', slug: 'architecture/storage-format' },
            { label: 'Semantics', slug: 'architecture/semantics' },
            { label: 'Projections', slug: 'architecture/projections' },
            { label: 'How Felix Is Tested', slug: 'architecture/testing' },
            { label: 'Correctness Evidence', slug: 'architecture/correctness-evidence' },
            { label: 'Metadata Raft', slug: 'architecture/metadata-raft' },
          ],
        },
        {
          label: 'Clients',
          collapsed: true,
          items: [
            { label: 'Choosing a Client', slug: 'clients/overview' },
            { label: 'Building Resilient Clients', slug: 'clients/resilient-clients' },
            { label: 'Errors Across Clients', slug: 'clients/errors' },
            { label: 'Auth and TLS', slug: 'clients/auth-and-tls' },
            {
              label: 'Rust',
              collapsed: true,
              items: [
                { label: 'Setup and configuration', slug: 'clients/rust' },
                { label: 'Publishing', slug: 'clients/rust/publishing' },
                { label: 'Subscribing', slug: 'clients/rust/subscribing' },
                { label: 'Cache Operations', slug: 'clients/rust/cache' },
                { label: 'Consumer Groups and Commits', slug: 'clients/rust/groups-and-commits' },
                { label: 'Clusters and Operations', slug: 'clients/rust/operations' },
              ],
            },
            { label: 'Python', slug: 'clients/python' },
            { label: 'TypeScript', slug: 'clients/typescript' },
            { label: 'C', slug: 'clients/c' },
            { label: 'C#', slug: 'clients/csharp' },
            { label: 'Go', slug: 'clients/go' },
            { label: 'Browsers (felix-gateway)', slug: 'clients/browsers' },
          ],
        },
        {
          label: 'Built on Felix',
          collapsed: true,
          items: [
            { label: 'Overview', slug: 'built-on-felix/overview' },
            { label: 'felix-canvas', slug: 'built-on-felix/canvas' },
            { label: 'felix-webhook-relay', slug: 'built-on-felix/webhook-relay' },
            { label: 'felix-arena', slug: 'built-on-felix/arena' },
            { label: 'felix-metro', slug: 'built-on-felix/metro' },
            { label: 'felix-blocks', slug: 'built-on-felix/blocks' },
            { label: 'KBL', slug: 'built-on-felix/agents' },
            {
              label: 'felixd',
              collapsed: true,
              items: [
                { label: 'Overview', slug: 'built-on-felix/felixd' },
                { label: 'Submitting work', slug: 'built-on-felix/felixd/submitting-work' },
                { label: 'Example workloads', slug: 'built-on-felix/felixd/examples' },
                { label: 'How it works', slug: 'built-on-felix/felixd/how-it-works' },
                { label: 'Workload contract', slug: 'built-on-felix/felixd/contract' },
                { label: 'Record formats', slug: 'built-on-felix/felixd/records' },
                { label: 'Running felixd', slug: 'built-on-felix/felixd/running' },
                { label: 'Terminology', slug: 'built-on-felix/felixd/terminology' },
              ],
            },
          ],
        },
        {
          label: 'API Documentation',
          collapsed: true,
          items: [
            { label: 'Broker API', slug: 'api/broker-api' },
            { label: 'Control Plane API', slug: 'api/control-plane-api' },
          ],
        },
        {
          label: 'Features',
          collapsed: true,
          items: [
            { label: 'QUIC Transport', slug: 'features/quic-transport' },
            { label: 'Pub/Sub Streaming', slug: 'features/pubsub' },
            { label: 'Sharding', slug: 'features/sharding' },
            { label: 'Queues and Consumer Groups', slug: 'features/queues' },
            { label: 'Atomic Commits', slug: 'features/atomic-commits' },
            { label: 'Distributed Cache', slug: 'features/cache' },
            { label: 'Kafka Compatibility', slug: 'features/kafka' },
            { label: 'MQTT', slug: 'features/mqtt' },
            { label: 'Performance Tuning', slug: 'features/performance' },
            {
              label: 'Benchmarks and reports',
              collapsed: true,
              items: [
                { label: 'Benchmarks', slug: 'features/benchmarks' },
                { label: '0.6.0 performance report', slug: 'features/v060-performance' },
                { label: 'Case Study: Throughput Ceiling', slug: 'features/performance-case-study' },
              ],
            },
            { label: 'Observability', slug: 'features/observability' },
          ],
        },
        {
          label: 'Deployment',
          collapsed: true,
          items: [
            { label: 'Running in Production', slug: 'deployment/production' },
            { label: 'Choosing a Configuration', slug: 'deployment/choosing-a-configuration' },
            { label: 'Local Development', slug: 'deployment/local' },
            { label: 'Docker Compose', slug: 'deployment/docker-compose' },
            { label: 'Kubernetes', slug: 'deployment/kubernetes' },
            { label: 'Adding and Removing Brokers', slug: 'deployment/scaling' },
            { label: 'Moving Shards by Hand', slug: 'deployment/moving-shards' },
            { label: 'Control-plane HA', slug: 'deployment/control-plane-ha' },
            { label: 'Backup and Restore', slug: 'deployment/backup-and-restore' },
            { label: 'Graceful Shutdown', slug: 'deployment/graceful-shutdown' },
            { label: 'Upgrades & Compatibility', slug: 'deployment/upgrades' },
            { label: 'Upgrading to 0.8', slug: 'release-notes/upgrading-to-0-8' },
            { label: 'Diagnosing a Cluster', slug: 'deployment/diagnosing' },
          ],
        },
        {
          label: 'Reference',
          collapsed: true,
          items: [
            { label: 'Terminology', slug: 'reference/terminology' },
            { label: 'Configuration', slug: 'reference/configuration' },
            { label: 'Environment Variables', slug: 'reference/environment-variables' },
            { label: 'Metrics', slug: 'reference/metrics' },
            { label: 'Error Codes', slug: 'reference/error-codes' },
            { label: 'felixctl Commands', slug: 'reference/felixctl' },
            { label: 'Troubleshooting', slug: 'reference/troubleshooting' },
            { label: 'FAQ', slug: 'reference/faq' },
          ],
        },
        {
          label: 'Release Notes',
          collapsed: true,
          // Overview and the per-version pages are generated from CHANGELOG.md
          // (scripts/gen-release-notes.mjs); version order comes from frontmatter.
          items: [
            { label: 'Overview', slug: 'release-notes' },
            { label: 'Upgrading to 0.8', slug: 'release-notes/upgrading-to-0-8' },
            { label: 'Upgrading to 0.7', slug: 'release-notes/upgrading-to-0-7' },
            { autogenerate: { directory: 'release-notes/releases' } },
          ],
        },
        {
          label: 'Development',
          collapsed: true,
          items: [
            { label: 'Contributing', slug: 'development/contributing' },
            { label: 'Building & Testing', slug: 'development/building' },
            { label: 'Fuzzing', slug: 'development/fuzzing' },
            { label: 'Project Structure', slug: 'development/project-structure' },
            { label: 'How Felix Works', slug: 'development/how-felix-works' },
            { label: 'Internals: The Publish Path', slug: 'development/internals-publish' },
            { label: 'Internals: Subscribe & Fanout', slug: 'development/internals-subscribe' },
            { label: 'Internals: Backpressure & Core Sharding', slug: 'development/internals-concurrency' },
          ],
        },
      ],
    }),
  ],
});
