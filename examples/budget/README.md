# AX Core Budget API Examples

These manifests exercise the AX Core Budget API (`Budget` resource + `UsageService`) end-to-end without modifying `Task` specs:

| File | Purpose |
|---|---|
| `task.yaml` | Immutable `Task` (`budget-demo-task`) with zero budget fields |
| `budget-10s.yaml` | Initial `Budget` (`budget-demo`) with `activeDuration: "10s"` and `warnAtPercent: [60]` |
| `budget-topup-30s.yaml` | Raises `activeDuration` to `"30s"` with `warnAtPercent: [80]` (clears `Exhausted` without auto-resuming) |
| `budget-0s.yaml` | Sets `activeDuration: "0s"` (revoked/zero budget, immediately exhausts & suspends) |
| `budget-warnonly.yaml` | Non-blocking `action: WarnOnly` budget (`activeDuration: "3s"`, `warnAtPercent: [50]`) on `unbudgeted-demo-task` |
| `unbudgeted-task.yaml` | `Task` (`unbudgeted-demo-task`) with no budget, proving policy-agnostic `UsageService` tracking |

## Quickstart (automated 7-step Kind demo)

Run against a running Kind cluster (defaults to context `kind-ax-e2e`):

```bash
./hack/demo-budget.sh
```

Useful flags:

```bash
./hack/demo-budget.sh --ax-bin ./bin/ax --server http://127.0.0.1:8080 --no-port-forward
./hack/demo-budget.sh --image "<digest-pinned-image>" --keep
```

## Manual Walkthrough

```bash
# 1. Attach budget before first resume (zero-unbudgeted-window)
ax apply -f examples/budget/task.yaml
ax apply -f examples/budget/budget-10s.yaml
ax get budgets
ax describe budget budget-demo

# 2. Resume, watch active-only usage tick, suspend and verify clock freezes
ax resume task budget-demo-task
sleep 3
ax usage task budget-demo-task
ax suspend task budget-demo-task
ax usage task budget-demo-task

# 3. Resume until 10s limit auto-suspends the task
ax resume task budget-demo-task
ax describe task budget-demo-task
ax describe budget budget-demo

# 4. Resuming while exhausted fails closed (FailedPrecondition)
ax resume task budget-demo-task

# 5. Top up (flips budget Active, does NOT auto-resume) then explicitly resume
ax apply -f examples/budget/budget-topup-30s.yaml
ax describe budget budget-demo
ax describe task budget-demo-task
ax resume task budget-demo-task

# 6. Tighten to 0s, unbrick via DeleteBudget, inspect unbudgeted usage
ax apply -f examples/budget/budget-0s.yaml
ax delete budget budget-demo
ax resume task budget-demo-task
ax apply -f examples/budget/unbudgeted-task.yaml
ax resume task unbudgeted-demo-task
ax usage task unbudgeted-demo-task
```
