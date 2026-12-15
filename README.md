# Tier-C MS MARCO/MiniLM: portable execution shapes across Cloud and HPC

This experiment accompanies the paper **“One Workload, Multiple Shapes:
Portable AI Orchestration across Cloud and HPC.”** It is staged for a future
addition to the MINERVA [HPC-Cloud repository](https://github.com/minerva4ai-eu/HPC-Cloud)
under `experiments/tier-c-msmarco-minilm/`.

This README is an intentionally small publication marker. The complete
reproducibility release is planned but is not included in this commit. It will
be added only after final licensing, security, provenance, and project-owner
review.

## Research objective

Tier-C studies whether one scientific AI workload can be expressed through a
portable workload contract and executed across Kubernetes and MareNostrum 5
without changing its scientific result contract. The comparison focuses on
execution shape, resource placement, timing boundaries, and reproducibility;
it does not claim that cloud and HPC hardware or scheduler policies are
identical.

## Portable Workload Specification (PWS)

The PWS fixes the workload identity, dataset selection recipe, model revision,
runtime policy, resource request, shard layout, command contract, output
schema, and verification gates. The intended scientific instance is:

- 100,000 MS MARCO passages in deterministic order;
- 32 contiguous shards of 3,125 passages;
- `sentence-transformers/msmarco-MiniLM-L6-cos-v5`, pinned by revision;
- 384-dimensional little-endian float32 embeddings with mean pooling and L2
  normalization;
- exact passage-ID ordering and matrix/PID-map checksums;
- offline runtime behavior after authorized input acquisition.

The PWS is designed to keep platform adapters separate from scientific
verification. Kubernetes and Slurm may differ in submission, scheduling,
staging, and accounting, but both must satisfy the same input, output, hash,
shape, dtype, finite-value, normalization, and shard-completeness gates.

## Execution platforms

### Kubernetes / Cloud

The cloud path uses one CPU-only Job per logical shard, immutable reviewed
runtime and input references, isolated output paths, and explicit resource
requests. Historical baseline evidence is reported with separate staging,
scheduler, scientific execution, aggregation, and verification boundaries.
Requests are not treated as measurements of consumed CPU or memory.

### MareNostrum 5 / Slurm

The MN5 path uses Slurm accounting for array-based primary spans where
applicable and runner timestamps for the single-allocation shape. Aggregation
is kept separate for PARITY and GROUPED and inside the allocation for LARGE.
Queue time is retained as a workflow metric but excluded from primary encoding
throughput. No new MN5 jobs are submitted by this publication marker.

## Execution shapes

Shapes use the tuple `(units, CPUs/unit, workers/unit, threads/worker,
shards/worker)` and preserve a 32-CPU allocation:

| Shape | Tuple | Interpretation |
| --- | --- | --- |
| PARITY | `(32, 1, 1, 1, 1)` | one single-threaded worker per shard |
| GROUPED | `(4, 8, 1, 8, 8)` | four eight-thread workers, eight shards each |
| LARGE | `(1, 32, 16, 2, 2)` | one allocation with sixteen two-thread workers |

The evaluation preserves all repetitions and workflow outliers. It does not
infer strictly sequential execution from non-overlapping intervals.

## Scientific equivalence and resource-matched evaluation

Scientific equivalence is established by exact matrix and PID-map hashes,
100,000-row coverage, 384-column shape, float32 dtype, deterministic PID
ordering, finite values, L2 normalization, and complete 32-shard provenance.

The resource-matched comparison reports allocated CPUs and scheduler-derived
requested memory separately from consumed-resource telemetry. Primary
encoding, queue, staging, aggregation, verification, and complete-workflow
spans are not conflated. The archived Kubernetes baseline and repeated MN5
campaign are reported as distinct, unmatched platform evidence when their
timing instrumentation is not comparable.

## Planned reproducibility release

Following final review, this directory is intended to receive a sanitized
release containing:

- PWS examples/schema and precise dependency pointers;
- reviewed Kubernetes manifests and Slurm templates for all three shapes;
- deterministic runner, aggregation, verification, statistics, and plot tools;
- environment pins and authorized acquisition/checksum instructions;
- frozen sanitized metrics and provenance excerpts;
- tests, reproduction guide, limitations, citation metadata, and a SHA-256
  manifest.

The release will not redistribute MS MARCO text, embeddings, model weights,
containers, raw infrastructure records, credentials, internal paths, or
unreviewed implementation artifacts. MS MARCO terms, model licensing, parent
repository licensing, security scanning, and publication governance must be
resolved before release.

## Status

This marker is **unpublished and pending explicit approval**. The previously
prepared sanitized candidate, validation reports, private audit ledger, and
SHA-256 manifest remain in the local staging workspace and are intentionally
not copied into this one-file proposed commit.
