# Kubernetes (Docker Desktop) + Argo CD

Kustomize entry point: `k8s/kustomization.yaml` (namespace `ticketmei`).

> The config files used by the ConfigMaps (`prometheus/prometheus.yml`,
> `rabbitmq/enabled_plugins`, `grafana/provisioning/**`, `grafana/dashboards/*.json`)
> are copies of the repository-root files because Kustomize can only read files
> inside `k8s/`. The Kubernetes Prometheus config intentionally scrapes each
> Inventory StatefulSet pod directly; keep that target list Kubernetes-specific.
> When changing the other shared config, update both copies.

## 1. Run it by hand (to check the manifests)

Docker Desktop -> Settings -> Kubernetes -> Enable (cluster type: kubeadm), then:

```powershell
kubectl get nodes

# local images with the tag the manifests use (:dev)
foreach ($s in "catalog","order","notification","payment","inventory","api-gateway") {
  docker build -t ghcr.io/goxzyp/sistemasdistribuidos/${s}:dev ./$s
}

kubectl apply --server-side -k k8s
kubectl get pods -n ticketmei -w
```

- API Gateway: http://localhost:8000
- Grafana: http://localhost:3000 (admin / admin)
- Prometheus: `kubectl port-forward -n ticketmei svc/prometheus 9090:9090`
- RabbitMQ UI: `kubectl port-forward -n ticketmei svc/rabbitmq 15672:15672`

`--server-side` is needed because the RabbitMQ dashboard ConfigMap is larger than
the 256 KB limit of the client-side apply annotation.

## 2. Argo CD

```powershell
kubectl create namespace argocd
kubectl apply -n argocd --server-side --force-conflicts -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml
kubectl get pods -n argocd -w

# admin password and UI (https://localhost:8080, user: admin)
kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath="{.data.password}" | % { [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($_)) }
kubectl port-forward -n argocd svc/argocd-server 8080:443

# tell Argo CD to follow the k8s/ folder of this repository (only once)
kubectl apply -f argocd/application.yaml
```

Argo CD checks Git every ~3 minutes; use **Refresh** in the UI to speed it up.

## 3. Rate limiter demo (POST /orders: 5 requests/s per IP)

```powershell
docker run --rm -i -v "${PWD}/k6:/scripts" -e BASE_URL=http://host.docker.internal:8000 grafana/k6:0.49.0 run /scripts/rate-limit-test.js
```

## 4. Circuit breaker test (50 orders/s)

The test runs for six minutes: two minutes with Payment healthy, two minutes
with Payment degraded, then two minutes after restoring Payment. By default it
injects an 80% HTTP 500 rate; add `-e FAULT_MODE=latency` to inject 10-second
Payment latency instead.

Open one terminal per port-forward, plus one to follow Order's circuit-breaker
transitions:

```powershell
kubectl port-forward -n ticketmei svc/order 8002:8002
kubectl port-forward -n ticketmei svc/payment 8004:8004
kubectl port-forward -n ticketmei svc/prometheus 9090:9090
kubectl logs -n ticketmei deployment/order --follow
```

In another terminal, run the default 80% error test:

```powershell
docker run --rm -i -v "${PWD}/k6:/scripts" -e ORDER_URL=http://host.docker.internal:8002 -e PAYMENT_URL=http://host.docker.internal:8004 grafana/k6:0.49.0 run /scripts/circuit-breaker-test.js
```

For the 10-second latency test, use the same command with
`-e FAULT_MODE=latency`.

Open http://localhost:9090 and query `circuit_breaker_state`:
`0` = CLOSED, `1` = OPEN, `2` = HALF_OPEN. The expected transitions are
CLOSED -> OPEN during degradation, then HALF_OPEN -> CLOSED after Payment is
restored. Compare the transition timestamps in Order's logs with the k6
`Payment degraded` / `Payment restored` messages. The k6 summary reports
latency by normal, degraded, and recovery phase; latency should fall during
fail-fast fallback and successful orders should return during recovery.

## 5. Saga test (1000 purchases of 20 tickets)

The test calls the services directly (the gateway rate limiter would answer
429 to almost everything), so open one terminal per port-forward:

```powershell
kubectl port-forward -n ticketmei svc/order 8002:8002
kubectl port-forward -n ticketmei svc/inventory 8005:8005
kubectl port-forward -n ticketmei svc/payment 8004:8004
```

```powershell
# every ticket is sold, 980 purchases are rejected for lack of stock
docker run --rm -i -v "${PWD}/k6:/scripts" -e ORDER_URL=http://host.docker.internal:8002 -e INVENTORY_URL=http://host.docker.internal:8005 -e PAYMENT_URL=http://host.docker.internal:8004 grafana/k6:0.49.0 run /scripts/saga-test.js

# same test with the Payment service failing, so the Saga compensations show up
docker run --rm -i -v "${PWD}/k6:/scripts" -e MODE=faults -e ORDER_URL=http://host.docker.internal:8002 -e INVENTORY_URL=http://host.docker.internal:8005 -e PAYMENT_URL=http://host.docker.internal:8004 grafana/k6:0.49.0 run /scripts/saga-test.js
```

## 6. Raft leader failover under reservation load

This test runs 100 continuous VUs against `POST /inventory/reserve`, while a
separate k6 scenario watches each replica's Raft metrics. It reports the
observed leader-election window, client recovery error rate, final stock, and
whether the surviving replicas have matching commit indexes. The election-window
error rate is calculated separately from timestamped k6 samples after the run.
Use a dedicated event with enough stock; the test does not reset or restore
stock and creates real reservations.

The `Saga e Inventory` Grafana dashboard includes a `Raft replication and
failover` row for leader role, term, commit index, replication p95 latency,
reservation 5xx rate, and stock per replica.

Open one terminal per Raft replica port-forward:

```powershell
kubectl port-forward -n ticketmei pod/inventory-0 18100:8005
kubectl port-forward -n ticketmei pod/inventory-1 18101:8005
kubectl port-forward -n ticketmei pod/inventory-2 18102:8005
```

Check the `raft_is_leader` metric on each port to find the current leader:

```powershell
curl.exe -s http://localhost:18100/metrics | Select-String '^raft_is_leader'
curl.exe -s http://localhost:18101/metrics | Select-String '^raft_is_leader'
curl.exe -s http://localhost:18102/metrics | Select-String '^raft_is_leader'
```

In another terminal, port-forward a pod that is not the current leader for the
load traffic. For example, if `inventory-1` is the leader:

```powershell
kubectl port-forward -n ticketmei pod/inventory-0 18005:8005
```

Do not use a Service port-forward for the load traffic: `kubectl port-forward`
selects one backing pod, and the tunnel can break if that pod is deleted.

After the load port-forward is ready, seed the dedicated test event once:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:18005/inventory/stock `
  -ContentType "application/json" `
  -Body '{"event_id":"evt-k6-raft","total_tickets":1000000}'
```

In another terminal, start the test:

```powershell
docker run --rm -i -v "${PWD}/k6:/scripts" `
  -e INVENTORY_URL=http://host.docker.internal:18005 `
  -e REPLICA_URLS=http://host.docker.internal:18100,http://host.docker.internal:18101,http://host.docker.internal:18102 `
  -e EVENT_ID=evt-k6-raft -e VUS=100 -e DURATION=120s `
  grafana/k6:0.49.0 run --out json=/scripts/raft-events.json /scripts/raft-failover-test.js
```

After k6 prints the baseline leader, identify its StatefulSet pod from the
`node_id` label in that pod's `/metrics` output, then delete that pod once
while the test is running:

```powershell
kubectl get pods -n ticketmei -l app=inventory
kubectl delete pod -n ticketmei inventory-X
```

Replace `inventory-X` with the leader pod name (for example `inventory-1`).
The pod ordinal maps to `node_id` as follows: `inventory-0` is node `1`,
`inventory-1` is node `2`, and `inventory-2` is node `3`.
The test's leader observer prints an upper-bound election window, measured
from the last observed leader to the next observed leader. Replica metrics
are sampled every 200 ms, so the reported time includes polling delay. At the end,
run the timestamp-based error-rate analysis:

```powershell
node .\k6\analyze-raft-failover.mjs .\k6\raft-events.json
```

The analyzer counts reservation starts and unexpected reservation errors inside
the recorded election windows. The k6 JSON summary also reports successful
reservations, expected out-of-stock responses, client recovery rate, overbooking
violations, and replica consistency. At least two replica port-forwards must
remain reachable through teardown. The deleted pod's port-forward may need to
be stopped after deletion; a restarted pod is not required for comparing the
two surviving replicas.


To reset pods:
kubectl rollout restart deployment/order -n ticketmei
kubectl rollout status deployment/order -n ticketmei

swap deployment/x