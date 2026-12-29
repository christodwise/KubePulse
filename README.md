<p align="center"><img src="docs/logo.svg" alt="KubePulse logo" width="96"></p>

<h1 align="center">KubePulse</h1>
<p align="center"><b>Know before it breaks.</b><br>
A calm, read-only Kubernetes dashboard with a live cluster map, a NOC wallboard, Mattermost alerts and AI root-cause diagnosis.</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.12-blue" alt="Python 3.12">
  <img src="https://img.shields.io/badge/dependencies-none-brightgreen" alt="No dependencies">
  <img src="https://img.shields.io/badge/memory-~15%20MiB-brightgreen" alt="About 15 MiB of memory">
  <img src="https://img.shields.io/badge/image-christoj%2Fkubepulse-2496ED?logo=docker&logoColor=white" alt="Docker image">
</p>

![KubePulse overview](docs/screenshots/overview.png)

KubePulse is one Python file (standard library only) and one HTML page. It runs in your cluster with
a read-only service account, uses about 15 MiB of memory, and works on EKS, AKS, GKE and plain
Kubernetes. The screenshots use demo data.

## Features

**See the cluster at a glance**
- The Overview opens on the one thing to look at first (a node that is down, or the worst failing workload and why), with Diagnose one click away. Beside it: CPU, memory, restarts and uptime today. Below it: a live CPU and memory chart with restarts marked, **Kubi's cause chain** for the worst problem (the rollout before it, the memory limit it hit, how many pods it affects, node pressure, with buttons to ask Kubi, open the logs or copy the rollback command), one "What's happening" stream of warnings, rollouts and recoveries, CPU and memory bars per node and database connection rings. Press ⌘K / Ctrl K to jump to a pod or node
- **Kubi**, a little robot IT engineer with glowing yellow eyes and a headset, has an expression for every moment: grinning when the cluster is healthy, sweating when it's degraded, panicking when it's critical, asleep when data is stale, celebrating when all is clear, and thinking or typing away while he diagnoses a pod
- A **3D cluster view**: every node is a platform and every pod a block on it, coloured by status. Block height shows how close a pod is to its CPU or memory limit (switch between them under the view; the wallboard shows both in turn), failing pods glow and bob, and a node that is under pressure or not ready gets a pulsing edge. Click a block to open the pod
- Dark or light theme (follows your computer until you pick one with `t`)
- **Resource utilization per pod**: CPU and memory used, shown as a percentage of the pod's request and of its limit, in the pods table and the pod panel (with the 24-hour peak)
- Pods, Nodes and Events pages with search and filters. The URL keeps your filters, so `/#pods?ns=prod&problems=1` is a link you can share
- Click a node (in the 3D view, the node bars or a Nodes card) to see only the pods running on it, with the node's status, CPU and memory on top. Link: `/#pods?node=<node name>`

**Understand why a pod is failing**
- Click any pod for a plain-language reason (OOMKilled, image pull errors, failed scheduling, crash loops), its events, and the logs of the current or **crashed** run
- **Deleted pods stay viewable for 3 days**: when a pod is replaced or deleted, Pods → *Deleted pods* still opens it with its last status, containers, events, memory before it went, and the logs KubePulse saved (it saves the logs of pods that are failing, restarting or shutting down). Kept on the data volume, so a KubePulse restart doesn't lose them
- **Diagnose** (AI) works like an on-call engineer. It reads the logs, checks the owning Deployment and its recent rollouts, compares sibling pods, checks the node, services / endpoints, the ConfigMaps and volumes the pod uses and the pod's own PostgreSQL activity (its app's connections, the queries it's running or waiting on, sessions it blocks, and the heaviest queries of its database user; needs `PG_URLS`), then reports the verdict, evidence, impact and the exact fix. Read-only; passwords, tokens and keys are removed before anything is sent
- **Why memory grew**: for a pod that was OOM-killed or is near its memory limit, Diagnose doesn't stop at "raise the limit". It looks at memory over each run (from Prometheus when the cluster has one, else KubePulse's own samples), how much room is left after startup, when the restarts happened, the runtime's memory settings (`-Xmx`, `MaxRAMPercentage`, `NODE_OPTIONS`...), what the crashed run was logging (most repeated messages, with numbers and ids removed) and the app's queries that return many rows, then names the trigger: a leak, a burst, a startup footprint close to the limit, or an outside event

**Spot patterns**
- **Insights** starts with a plain-language *Summary*, most serious first, each item linked to the pod or page to look at. Below it:
  a 24-hour restart timeline with the numbers behind it, a daily uptime score with a 7-day trend, top offenders (with usage against each pod's own limits),
  node capacity (reserved vs used), namespaces at a glance, **resource waste** with suggested requests,
  recent changes, short-lived pods, cert-manager certificate expiry, and **volumes with the space actually used** (from Prometheus)

**Know what changed**
- **Rollout tracking**: every new version of a Deployment, StatefulSet or DaemonSet, with what changed (image `2.4.0 → 2.4.1`, resources, environment, restart) and how its pods are doing now. Rollouts show as dashed lines on the restart timeline, and a crashing pod's alert says "🚀 Rolled out 6m ago · app: 2.4.0 → 2.4.1"
- Mattermost gets 🚀 when a rollout starts and ⚠️ when one is followed by failing pods or doesn't finish in 15 minutes

**A daily or weekly digest in Mattermost** 📬: uptime, restarts (and which workloads), rollouts, what's broken right now, certificates and volumes running out, the busiest pods, waste worth fixing and a 🐘 **Databases** part (each server's peak connections over the period, replica lag now and the three heaviest queries of the last hour, values removed; left out when no database is monitored). Sent at `DIGEST_TIME` in `DIGEST_TIMEZONE`; **Send today's digest now** on the Events & alerts page

**Get told when something breaks**
- **Mattermost alerts** for failing pods, pods stuck pending or not ready, OOM kills, **pods using 90% of their CPU or memory limit** for 3 minutes, **nodes** (not ready, memory / disk / PID pressure, CPU or memory above 90% for 3 minutes, almost out of pod slots, cordoned for a while), certificates about to expire, volumes filling up, and recoveries. Each problem alerts once; flapping problems are held back. Every kind of problem has its own emoji (🧠 out of memory, 🔁 crash loop, 📦 image pull, ⏳ pending, 🖥️ node, 🔐 certificate, 💾 volume), and recoveries arrive as ✅ All clear 🎉. Alerts link straight to the pod in KubePulse and use readable reasons ("Startup probe failed: /actuator/health timed out", not raw messages with pod IPs). When a pod goes into **CrashLoopBackOff** or is **OOMKilled**, a short 🤖 **AI analysis** follows the alert: the likely cause, the log line that shows it, and the fix
- **Wallboard / NOC mode** for an office TV at `/wall`: a big headline naming what is wrong, a heartbeat line, a **living 3D cluster view** (pods gently breathe with their load, a node with failing pods sends out red ripples, light sparks travel between nodes and the camera slowly drifts, so a frozen screen is easy to spot; all of it stops for viewers who ask for reduced motion), a 24-hour restart view and the **top CPU and memory users of the last 24 hours** rotating, CPU / memory / restarts / uptime tiles, what needs attention with the numbers that matter, CPU and memory bars per node, today's rollouts (workload, new image tag and whether it is healthy), a live ticker along the bottom, a 🐘 **database tile** per PostgreSQL server (up or down, connections used of the maximum, replica lag; amber or red on the same rules as the Databases page), and the whole screen turns red when something is critical. The public wallboard only gets those numbers, a problem count and rollout names with their image tags, never queries, rollout change details, app names or connection details. If the data goes stale, the board greys out behind a clear warning instead of showing old numbers as live
- Optional **sound**: a monitor beep when a pod starts failing, a flatline when a node goes down, a chime when everything recovers. Browsers only allow audio after a click, so after a reload the wallboard shows *Tap to enable sound*

**Watch your PostgreSQL databases** 🐘
- A **Databases** page with a card per server: up or down, connections used of the maximum (active, idle, idle in transaction), transactions per second, cache hit rate, replication lag on replicas, rollbacks, deadlocks, temp-file spills, locks held, total size, the largest databases and trend charts for connections and transactions
- An **All databases** table listing every database on every server, filterable by server and sortable by any column: size and growth over the last day, connections, transactions per second, cache hit, rollbacks, deadlocks and temp files. Handy on a shared server with 20+ databases
- **Connections by app**: every connection matched to the pod and workload it comes from, so you see each app's connection pool from the database side: how many it holds, how many are busy, idle, stuck in an open transaction or waiting on a lock
- **Running now**: queries running for a second or more, transactions left open, and lock waits with who is blocking whom
- **Slow queries** from `pg_stat_statements`: by total time, by time per call, or for just the last hour, with calls, slowest run, share of all database time and cache hit rate
- Mattermost alerts (🐘) when a database is down, connections pass 85% of the maximum, a replica falls behind, a query runs over 5 minutes, a transaction is left open, or sessions wait on locks. They also show in the Insights summary, and **Diagnose** checks the databases when a pod's logs point at them
- Health comes from the `postgres_exporter` sidecar (found automatically, no password needed). Connections per app, running queries and slow queries need a read-only `pg_monitor` user in `PG_URLS`. Values in queries (names, emails, ids) are replaced by `?` before they're shown, alerted or sent to the AI

**Maintenance mode** 🛠️
- Start it from the top bar for 30 minutes to 8 hours, until a set time, or **until you stop it**, for the whole cluster or chosen namespaces, with a reason
- While it's on: no alerts, rollout warnings, AI analyses or sounds for anything in scope; a banner on every page; a calm purple wallboard instead of red
- Mattermost is told when it starts and ends. When it ends, anything still broken is reported; problems that fixed themselves during the window aren't

**Signed in, except the TV**
- A sign-in page protects everything: pods, logs, events and diagnosis. It's a single clean card with Kubi peeking over the top: he greets you, covers his eyes while you type your password, looks sad when it's wrong and celebrates when you're in.

**Keyboard**: `/` search · `p` problems only · `t` theme · `f` wallboard · `s` sound · `1`–`6` pages · `?` help

## Screenshots

**Meet Kubi.** One robot, twelve moods, each used where it fits.

![Kubi's moods](docs/kubi-moods.png)

| Sign in | Diagnose |
|---|---|
| ![Sign in](docs/screenshots/login.png) | ![Diagnose](docs/screenshots/ai-investigation.png) |

| Crashed-run logs | Dark mode |
|---|---|
| ![Pod logs](docs/screenshots/pod-logs.png) | ![Dark mode](docs/screenshots/overview-dark.png) |

**Wallboard (NOC mode)** at `/wall`, scaled to fit any screen from a laptop to a 4K TV:

![Wallboard](docs/screenshots/wallboard.png)

**Insights**

![Insights](docs/screenshots/insights.png)

## Quick start

```bash
kubectl apply -f kubepulse.yaml
kubectl -n kubepulse port-forward svc/kubepulse 8080:80
kubectl -n kubepulse logs deploy/kubepulse | grep "Sign in as"   # the generated admin password
# open http://localhost:8080 and sign in; the TV link is http://localhost:8080/wall
```

That's all you need. Set your own users, Mattermost alerts and AI diagnosis in the Secret; see below.
The image `christoj/kubepulse` is published for `linux/amd64` and `linux/arm64`.

**Keep your real config out of git**: copy `kubepulse.yaml` to `kubepulse.local.yaml`, put your
passwords, webhook URL, API key and hostnames in the copy, and deploy that. `*.local.yaml` is in `.gitignore`.

## Configuration

Set these in the Deployment in `kubepulse.yaml`. Every setting is optional.

| Variable | Default | What it does |
|---|---|---|
| `CLUSTER_NAME` | found automatically | The environment name, e.g. `Acme PROD`. Leave it empty and KubePulse reads it from the cluster: the node labels on AKS, eksctl and Cluster API, the `aws-node` or cluster-autoscaler settings on EKS, the metadata server on GKE, or `kubeadm-config`. Set it to use a friendlier name. Shown on the dashboard and in alerts, and as a large tag on the wallboard: red for prod, amber for QA / UAT / staging / preprod, green for dev |
| `DASHBOARD_URL` | learned | Your KubePulse URL for links in alerts. If empty, KubePulse uses the address it was opened at by a signed-in user |
| `NAMESPACES` | all | Comma-separated list to limit what KubePulse sees, e.g. `prod,uat` |
| `POLL_SECONDS` | `20` | How often KubePulse reads the cluster |
| `WALLBOARD_PUBLIC` | `true` | Serve the wallboard at `/wall` without sign-in. `false` makes it need a sign-in too |
| `SESSION_HOURS` | `12` | How long a sign-in lasts |
| `TRUSTED_PROXIES` | `1` | How many proxies in front of KubePulse add to `X-Forwarded-For` (the Ingress = 1, a load balancer that adds it too = 2). The sign-in limit of 10 wrong passwords per 10 minutes counts per address, read from that many entries from the right; `0` ignores the header |
| `AUTH` | `on` | `off` turns sign-in off entirely, e.g. behind your own single sign-on proxy |
| `ALERT_PENDING_MINUTES` | `3` | Alert on pods pending or not ready for this long |
| `ALERT_COOLDOWN_MINUTES` | `30` | Don't re-alert a problem that comes back within this window |
| `ALERT_RESOLVED` | `true` | Also post when a problem recovers |
| `CERT_WARN_DAYS` | `14` | Alert when a certificate expires within this many days |
| `PVC_WARN_PERCENT` | `85` | Alert when a volume is this full |
| `NODE_CPU_WARN_PERCENT` | `90` | Alert when a node's CPU stays this busy for `ALERT_PENDING_MINUTES` (`0` = off) |
| `NODE_MEM_WARN_PERCENT` | `90` | Alert when a node's memory stays this full for `ALERT_PENDING_MINUTES` (`0` = off) |
| `POD_CPU_WARN_PERCENT` | `90` | Alert when a pod uses this much of its CPU limit for `ALERT_PENDING_MINUTES` (it is being slowed down). Pods without a CPU limit on every container are skipped (`0` = off) |
| `POD_MEM_WARN_PERCENT` | `90` | Alert when a pod uses this much of its memory limit for `ALERT_PENDING_MINUTES` (an OOMKill is close). Pods without a memory limit on every container are skipped (`0` = off) |
| `POD_HISTORY_DAYS` | `3` | How long deleted pods (status, events, saved logs) stay viewable |
| `PROMETHEUS_URL` | auto | Where to read volume usage. Found automatically (e.g. `prometheus-operated`); set it if yours has an unusual name |
| `PVC_STATS` | `false` | Without Prometheus, read volume usage from the kubelet instead (see Permissions) |
| `OPENAI_MODEL` | `gpt-4o-mini` | Model used for diagnosis |
| `OPENAI_BASE_URL` | OpenAI | Any OpenAI-compatible chat completions API |
| `AI_MAX_STEPS` | `8` | Maximum tool-calling rounds per diagnosis |
| `DEPLOY_ALERTS` | `true` | Post rollouts to Mattermost, and warn when one is followed by failing pods |
| `DIGEST` | `daily` | `daily`, `weekly` or `off` |
| `DIGEST_TIME` | `09:00` | When to send the digest (24-hour clock) |
| `DIGEST_DAY` | `mon` | Day for the weekly digest |
| `DIGEST_TIMEZONE` | `UTC` | Time zone for `DIGEST_TIME`, e.g. `Asia/Kolkata` |
| `AI_ALERTS` | `true` | Post a short AI analysis after CrashLoopBackOff alerts (needs `OPENAI_API_KEY`) |
| `AI_ALERTS_PER_HOUR` | `10` | Most AI analyses sent per hour, so a big outage can't run up the bill |
| `DB_MONITORING` | `on` | `off` turns the Databases page and database alerts off |
| `PG_EXPORTERS` | auto | postgres_exporter URLs, comma-separated. Empty = find Services on port 9187 (e.g. Bitnami's `postgresql-primary-metrics`) |
| `DB_POLL_SECONDS` | `30` | How often KubePulse checks the databases |
| `DB_CONN_WARN_PERCENT` | `85` | Alert when a server uses this share of `max_connections` |
| `DB_LAG_WARN_SECONDS` | `60` | Alert when a replica is this far behind |
| `DB_LONG_QUERY_MINUTES` | `5` | Alert on queries running, transactions left open, or lock waits longer than this |
| `DB_IGNORE_APPS` | `pg_dump,pg_basebackup,pg_restore` | `application_name`s whose long queries are expected, such as backups |

Secrets go in the `kubepulse-secrets` Secret:

| Key | What it does |
|---|---|
| `ADMIN_PASSWORD` | The admin password, set straight in the YAML (username `ADMIN_USER`, default `admin`) |
| `KUBEPULSE_USERS` | Who can sign in: `admin:password,ops:another`. Empty = a random `admin` password, printed once in the pod log (it changes on every restart) |
| `SESSION_SECRET` | Any long random string (`openssl rand -hex 32`). Keeps people signed in when KubePulse restarts |
| `MATTERMOST_WEBHOOK_URL` | Incoming webhook for alerts. Use **Send test message** on the Events & alerts page to check it |
| `OPENAI_API_KEY` | Turns on AI diagnosis |
| `PG_URLS` | Read-only PostgreSQL connections for slow queries, running queries and connections per app, comma-separated: `postgresql://kubepulse:password@postgresql-primary.prod.svc:5432/postgres`. Add `?sslmode=require` to insist on TLS (the default `prefer` uses it when offered). To name a server yourself, put `namespace/name=` in front |

### PostgreSQL

KubePulse reads the `postgres_exporter` Services on its own. For the rest, create a monitoring user
on the primary and put it in `PG_URLS` (one entry per server; the replica can use the same user):

```sql
CREATE ROLE kubepulse LOGIN PASSWORD 'choose-one';
GRANT pg_monitor TO kubepulse;
```

Slow queries need `pg_stat_statements`. On the Bitnami chart, set
`primary.extendedConfiguration: "shared_preload_libraries = 'pgaudit,pg_stat_statements'"` (keep
anything already in the list), let the primary restart, then run
`CREATE EXTENSION pg_stat_statements;` in the database `PG_URLS` points at. The Databases page
tells you if it's missing.

KubePulse signs in with SCRAM-SHA-256 (or MD5), and every query it sends runs in a read-only
transaction with a 5-second statement timeout. If the database has a NetworkPolicy, allow port
5432 (and 9187 for the exporter) from the `kubepulse` namespace.

**Using Claude instead of OpenAI**: Anthropic offers an OpenAI-compatible endpoint. Set
`OPENAI_BASE_URL=https://api.anthropic.com/v1`, an Anthropic key in `OPENAI_API_KEY`, and
`OPENAI_MODEL=claude-sonnet-5`. (Not tested yet.)

The pod needs outbound HTTPS to Mattermost and to the AI provider, and access to Prometheus inside the cluster for volume usage
(and to PostgreSQL on 5432 and its exporter on 9187, for the Databases page).

## Exposing it

`kubepulse.yaml` includes an optional nginx Ingress that serves KubePulse under a path such as
`https://kubepulse.example.com/kubepulse`. The page works at any path prefix, and the TV link is
that path plus `/wall`.

Everything except the wallboard needs a sign-in, so set `KUBEPULSE_USERS` to your own passwords
before exposing it. Sign-in uses a signed, HttpOnly cookie (Secure over HTTPS), and ten wrong
passwords from one address lock it out for ten minutes. For company-wide single sign-on, put an
authenticating proxy such as oauth2-proxy in front and set `AUTH=off`.

## Permissions

KubePulse is read-only. It can't change anything in the cluster and it can't read Secrets.

| Resource | Why |
|---|---|
| pods, nodes, events, pod logs | Dashboard, pod details, logs |
| deployments, replicasets, statefulsets, daemonsets, jobs, cronjobs | Diagnosis: owning workload and rollouts |
| services, endpoints, configmaps, persistentvolumeclaims | Diagnosis, volume list, finding Prometheus |
| metrics.k8s.io | CPU and memory usage (needs metrics-server) |
| cert-manager.io certificates | Certificate expiry |
| nodes/proxy *(off by default)* | Volume usage when there's no Prometheus. A powerful permission, so it's commented out |

## How it works

```
Kubernetes API ──► background poller (every POLL_SECONDS) ──► in-memory snapshot ──► signed-in browsers
                         │                                  └─► trimmed copy ──► public wallboard (/wall)
                         ├─► trend history, insights  (small emptyDir, survives restarts)
                         └─► Mattermost alerts
postgres_exporter, PG_URLS ──► database thread (every DB_POLL_SECONDS) ──► same snapshot and alerts
```

- One background thread reads the cluster from the API server's cache (`resourceVersion=0`); every browser gets the same in-memory result, so opening more tabs adds no load on the cluster
- Browsers stop polling when their tab is hidden; an unchanged snapshot costs a 304
- Certificates and volumes are refreshed every 5 minutes
- Diagnosis runs as a tool-calling loop over the read-only tools in `app.py`
- Databases are checked in their own thread, so a slow or unreachable database never delays the cluster view. KubePulse speaks the PostgreSQL protocol itself (about 150 lines), so it still needs no driver

## Development

Against a real cluster:

```bash
kubectl proxy --port=8001 &
K8S_API=http://127.0.0.1:8001 DATA_DIR=/tmp KUBEPULSE_USERS=admin:dev python3 app.py
# open http://localhost:8080
```

Without a cluster, `dev/fake_cluster.py` serves a fake Kubernetes API with failing pods, a scripted
AI model, a PostgreSQL primary and replica with exporters, and a Mattermost webhook that prints what it receives. `dev/screenshots.mjs` retakes the
README screenshots with headless Chrome:

```bash
python3 dev/fake_cluster.py &
K8S_API=http://127.0.0.1:8911 DATA_DIR=/tmp KUBEPULSE_USERS=admin:demo \
  OPENAI_API_KEY=x OPENAI_BASE_URL=http://127.0.0.1:8912/v1 MATTERMOST_WEBHOOK_URL=http://127.0.0.1:8913/hook \
  PG_URLS=prod/postgres=postgresql://kubepulse:demo@127.0.0.1:8914/postgres python3 app.py
node dev/screenshots.mjs docs/screenshots http://localhost:8080
```

Build and push a multi-arch image:

```bash
docker buildx create --name multiarch --driver docker-container --use   # once
docker buildx build --platform linux/amd64,linux/arm64 -t <you>/kubepulse:<tag> --push .
```

## Limitations

- Trend history, the uptime score, restarts, rollouts, each database's daily peak connections, the digest date and **deleted pods** (`pods.json`, a few MB) are kept on a 1 GiB volume (`kubepulse-data`), so they survive restarts and the pod moving. The 7-day trend fills in as KubePulse runs
- Rollouts are detected while KubePulse is running; a rollout that happens while it's down isn't recorded
- One KubePulse per cluster
- Certificate expiry comes from cert-manager only, because KubePulse doesn't read TLS Secrets
- metrics-server is needed for CPU and memory (on by default in AKS; install it on EKS)
- Databases: PostgreSQL only for now. Slow-query history is the last hour (from KubePulse's own samples) plus everything since `pg_stat_statements` was last reset; it isn't kept across KubePulse restarts

---

<p align="center">Made with ❤️ for on-call teams</p>
