# web-crawler

##  High-level architecture

Kafka is your global intake/backlog. Sharding key = hostname (host-affinity). Same host → same partition → same pod.

Each pod (owner of some partitions) runs:

* Intake: consumes discover (URLs).

* Dedup/claim: idempotent PutIfAbsent(urlHash64) in a KV store.

* Robots+politeness: compute per-host crawlDelay.

* Frontier queues: disk-backed per host (Pebble/RocksDB), tiny RAM index.

* Scheduler: per-host concurrency (1–2) + nextEligibleAt dispatch.

* Fetcher: HTTP client pool with global in-flight cap.

* Producer: discovered links → back to Kafka (discover).

## Kafka topics & partitioning

frontier.discover (URLs to consider)

Partitions: 128–256 (≫ pods)

Key = hostname (bytes) → Kafka hashes to a partition

Value = canonical URL (string/JSON)

Retention: 1–3 days; compression: zstd/lz4

(Optional) frontier.results for metrics/content metadata.

All pods share one consumer group → each partition is processed by exactly one pod at a time.

## Dedup/claim (exactly-once effect)

Canonicalize URL → urlHash64 (xxhash).

Authoritative “seen” store:

Local SSD KV (Pebble/RocksDB) per pod/partition, key=urlHash64, value=small meta; or

Central DB (Postgres/Cockroach/Dynamo) with UNIQUE(url_hash) and INSERT … ON CONFLICT DO NOTHING.

Optional front Bloom/Cuckoo in RAM sized for new per-epoch URLs to cut KV lookups.

Rule: KV is the source of truth. Bloom only hints.

## Disk-backed per-host queues (keep RAM tiny)

Keep only small host state in RAM; store URLs on disk:

Key schema (Pebble):
host \x00 nextAtBE \x00 seqBE -> {url, priority, small meta}

nextAtBE = next eligible time (big-endian) so lexicographic order == time.

seqBE = tie-breaker.

RAM per host: {inFlight, maxConc, nextAt, depth} (a few dozen bytes).

A min-heap keyed by nextAt to know the next host to wake.

## Scheduler (per pod)

Dispatch only when both:

inFlight(host) < maxConc(host) (e.g., 1–2), and

now >= nextAt(host) (robots crawl-delay/backoff respected).

On dispatch:

Pop 1 URL from that host’s disk queue up to now.

Increment inFlight, set nextAt = now + crawlDelay.

Submit to fetcher pool (global inflight semaphore).

On completion:

Decrement inFlight.

If 429/503 with Retry-After, push nextAt = max(nextAt, now + retryAfter+jitter).

## Robots & politeness

Cache robots.txt per host with ETag/L-M; 404 → allow; 401/403 → disallow; 5xx → temporary disallow.

Crawl-delay from robots, else default (e.g., 1–2s).

Per-IP optional throttle if CDNs block shared IPs.

Per-host concurrency 1–2; HTTP/2 + keep-alive. 

## Backpressure & flow control

If a host queue depth > threshold, pause its Kafka partition (franz-go can pause/resume) until it drains.

Global inflight semaphore (e.g., 2000) keeps CPU/memory stable.

## Handling hot hosts

First, scale up the owning pod (resources, inflight).

If still hot, sub-shard just that host: key as host#(hash(path)%K) → multiple partitions/pods, plus a distributed per-host token bucket (Redis/Lua) to keep politeness global.

Or add a tiny rekeyer (Flink/KStreams) that dynamically splits hot hosts.

## Failure, replay, elasticity

Pod dies → Kafka reassigns partitions; messages may replay; claim step drops dupes.

Keep KV on a PV (or use central DB) for continuity.

Cooperative-sticky rebalancing reduces churn.