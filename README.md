## AI-Augmented Multi-Rail Payment Gateway Simulator

## Overview

Full interactive simulator of the RFC-001 architecture: message-driven payments across 4 rails with batch processing, DLQ reprocessing, deposit sweeps, reconciliation, chaos engineering, Flagsmith feature flags, and KEDA autoscaling.

## Tabs

| Tab | Purpose |
|-----|---------|
| **Dashboard** | Single payments, payouts, deposits, status summary, queues, KEDA workers |
| **Operations** | Batch processing, deposit sweeps, DLQ reprocessing, reconciliation engine |
| **Chaos** | 13 experiments + 3 presets for resilience testing |
| **Payments** | State machine diagram and full payment history with batch tags |
| **Messages** | RabbitMQ flow with correlation IDs, poison/dup/reprocessed markers |
| **Flags** | Flagsmith toggles for rails, AI, rollouts, kill switches, auto-fix |
| **Infra** | Architecture layers with live service health and KEDA scaling events |
| **Ledger** | Double-entry ledger with auto-fixed entries marked |

---

## Operations Center

### Batch Processing (RFC-001 §3: Batch Orchestrator)

Create bulk operations that fan out through the saga pipeline:

1. Go to **Operations** tab
2. Configure: Type (payment/deposit/payout), Size (5-100), Rail
3. Click **▶ Create Batch**
4. Each item is individually enqueued to `batch.process` queue
5. Watch the progress bar fill as items process through the saga
6. Final status: `Completed`, `PartialSuccess`, or `Failed`

Batch payments carry a `batch_id` through the entire saga — visible in the Payments tab as `[batch]` tags. KEDA scales a dedicated `Batch` worker pool based on queue depth.

### Deposit Sweep (RFC-001 §2: Deposit Watcher)

Scan all blockchain rails for incoming deposits:

1. Click **🔍 Run Deposit Sweep**
2. The sweep scans Solana, EVM, and Bitcoin rails
3. Each discovered deposit is published as a `deposit.detected` event
4. Deposits auto-post to the ledger via the `deposit.watch` consumer

### DLQ Reprocessing (RFC-001 §3: Reprocessing Orchestrator)

Pull failed messages from the Dead Letter Queue and re-route them:

1. Generate DLQ messages: inject failures or run chaos experiments
2. Click **🔄 Reprocess 5**, **Reprocess 25**, or **Drain All**
3. Messages are reset (attempt=1) and routed back to their origin queue
4. Reprocessing runs are tracked with success/routed counts
5. Toggle `reprocessing.auto.enabled` flag to enable/disable automatic reprocessing

### Reconciliation Engine (RFC-001 §4: Reconciliation Worker)

Compare settled payments against ledger entries:

1. Click **🔍 Run Reconciliation**
2. The engine checks for:
   - **Missing ledger entries** — payment Succeeded but no ledger posting
   - **Double-posts** — multiple ledger entries for same payment (chaos-induced)
   - **Orphan entries** — ledger entry exists but payment isn't Succeeded
   - **Amount mismatches** — ledger amount ≠ payment amount
3. Toggle **Auto-fix** to automatically create missing ledger entries
4. Run reconciliation after chaos experiments to see how many discrepancies were introduced

---

## Demo Scenarios

### 1. Batch Payment Processing
1. Start simulator → Operations → Type: payment, Size: 25, Rail: solana
2. Click **▶ Create Batch** → watch progress bar and live feed
3. Switch to Payments tab: see `[batch]` tagged payments flowing through states
4. Check Dashboard: observe queue depth spike and KEDA scaling up Batch workers

### 2. Deposit Sweep + Reconciliation
1. Run a few single payments first (let them succeed)
2. Operations → **Run Deposit Sweep** → observe deposits auto-posted to ledger
3. Click **Run Reconciliation** → should show "Clean" status
4. Now run **Ledger Dup** chaos experiment for 10s
5. Run reconciliation again → shows double-post discrepancies

### 3. Failure → DLQ → Reprocess → Recover
1. Click **⚡+Fail** 3 times to get ~60% failure rate
2. Create a batch of 50 payments
3. Watch DLQ fill up in Messages tab
4. Reset failure rate → Operations → **Drain All** from DLQ
5. Watch reprocessed messages succeed through the pipeline
6. Run reconciliation to verify everything settled correctly

### 4. Chaos + Reconciliation Audit
1. Run **Cascading Failure** chaos preset (30s)
2. Create a batch of 25 payments during the chaos
3. Wait for chaos to expire
4. Run reconciliation → observe missing ledger entries (Redis was down)
5. Enable **Auto-fix** toggle → run reconciliation again
6. Check Ledger tab: auto-fixed entries marked with ✅

### 5. Multi-Rail Batch Comparison
1. Create 4 batches: 25 payments each on solana, evm, bitcoin, ach
2. Compare completion times and success rates across rails
3. Run reconciliation to verify all settled payments have ledger entries

### 6. Full Game Day
1. Start simulator
2. Create 3 payment batches (different rails)
3. Run a deposit sweep
4. Launch **Game Day: Full** chaos preset
5. Observe: failures, retries, DLQ growth, KEDA scaling
6. Stop chaos → reprocess DLQ → run reconciliation
7. Enable auto-fix if needed → verify clean state

---

## Architecture

```
                    ┌──────────────────────────────────┐
                    │        Operations Center          │
                    │  Batches · Sweeps · Reprocessing  │
                    │         Reconciliation            │
                    └────────────┬─────────────────────┘
                                 │
                    ┌────────────▼─────────────────────┐
                    │         RabbitMQ Exchanges         │
                    │  payments.commands · rail.commands │
                    │  payments.events · payments.dlq    │
                    └────────────┬─────────────────────┘
                                 │
              ┌──────────────────┼──────────────────┐
              ▼                  ▼                   ▼
        ┌──────────┐    ┌──────────────┐    ┌────────────┐
        │ tx.build │    │ batch.process│    │deposit.sweep│
        │ tx.submit│    │              │    │             │
        │ tx.status│    │              │    │             │
        └────┬─────┘    └──────┬───────┘    └──────┬─────┘
             │                 │                    │
        ┌────▼──────────────── ▼────────────────────▼────┐
        │              Rail Adapters                      │
        │    Solana · EVM · Bitcoin · ACH                 │
        └────────────────────┬───────────────────────────┘
                             │
                    ┌────────▼─────────┐
                    │   Ledger Service  │
                    │   (double-entry)  │
                    └────────┬─────────┘
                             │
                    ┌────────▼──────────────┐
                    │  Reconciliation Engine │
                    │  (compare & auto-fix)  │
                    └───────────────────────┘
```

## New Queues

| Queue | Purpose |
|-------|---------|
| `batch.process` | Individual batch items awaiting processing |
| `deposit.sweep` | Deposit sweep commands across rails |
| `reconcile.run` | Reconciliation run commands |

## Feature Flags

| Flag | Default | New? |
|------|---------|------|
| `batch.parallel.enabled` | ON | ✓ |
| `reconciliation.auto_fix.enabled` | OFF | ✓ |
| All previous flags | Same | |
