# Runbook: what a person does when the connection between the two sites breaks

This page is for the person who looks after the pipeline. The pipeline has two sites. The **cloud site** is a small k3s cluster on AWS (namespace `ca4`): Kafka, the processor, MongoDB, the REST API, and Prometheus, Loki and Grafana. The **edge site** is a laptop with Docker: a producer that makes events and keeps them on its disk until Kafka has confirmed them. One WireGuard tunnel joins the two sites, and everything the edge sends and everything Prometheus reads from the edge goes through it. The person who looks after the pipeline also has a second way into the cloud site, an SSH forward for `kubectl` (the control path), which does not use the tunnel.

When the tunnel breaks, nothing is lost: the producer keeps making events, writes each one to its disk first, and sends them again when the tunnel is back. A person is needed to find out why it broke and to bring it back. This page lists those steps in the order a person does them. A command starts with `make` when the Makefile has a shortcut.

**Where things are.** Look first: section 1. What happens in each failure (keeps running, degraded, stops): section 2. The tunnel, Kafka and storage incidents: sections 3 to 5. The failure drill: section 6. Healthy again: section 7. The manual steps and the hand tests: section 8. What was not tested: section 9. Bring-up from nothing: section 10. Tear-down: section 11. Not sure what broke: `make health`, section 12.

**`kubectl` on this page.** The Kubernetes API is not open to the internet. `make admin-up` opens an SSH forward to it, and the kubeconfig of this cluster is `.secrets/kubeconfig.yaml`. So a `kubectl` command from this page is typed in the CA4 folder, after `make admin-up`, with the kubeconfig in front of it, for example `KUBECONFIG=$PWD/.secrets/kubeconfig.yaml kubectl -n ca4 get pods`. Every `make` target that talks to the cluster does both by itself.

**Status of this page.** The tunnel drill (section 6), the look-first step and the probe (section 1) and the health checks (section 7) were run on the real sites on 1, 2 and 4 December 2026; the saved output is in `evidence/`. The manual steps of section 3 were run once by hand on 2 December 2026 (`make tunnel-down`, `make tunnel-status`, the question to Prometheus that `make alerts` asks, `make tunnel-up`, `make rest-demo`). Rows marked "designed, not run" in section 2, and section 9, say what was not run. On 4 December 2026 `make health`, `make egress` and the circuit breaker were run on the third site, Kafka, MongoDB and the monitoring stack were stopped on purpose while the edge site ran, the tunnel was cut for 10 minutes, and the gateway machine was stopped and started again (the text below the table of section 2, sections 3, 6, 8 and 12; README section 8 lists the files). The files show UTC, six hours ahead of central time, so the tests of that evening carry the date 5 December inside them. Nothing here is claimed as tested that was not.

## 1. Look first: where does it break?

If you do not know yet which part broke, run `make health` first (section 12): it says OPERATING, DEGRADED or STOPPED and names the cause. Then run `make tunnel-status`. It shows the two edge containers, the age of the last WireGuard handshake, the producer's numbers, and the **probe**: three plain connection tests that tell the tunnel, the cloud site and the internet apart.

| What the probe says | What it means | Go to |
|---|---|---|
| `OK` | the tunnel carries traffic and the Kafka door of the cloud site answers | nothing to do; if events still pile up, section 4 |
| `TUNNEL` | the gateway machine answers outside the tunnel, but nothing passes through the tunnel | section 3 |
| `CLOUD SITE` | the tunnel works, but the Kafka door does not answer | section 4 (and section 5 if events arrive but are not stored) |
| `GATEWAY OR INTERNET` | the gateway machine does not answer even outside the tunnel | section 3, steps 4 and 5 (your internet, your address, or the gateway machine) |

The three tests behind the verdict: the gateway's tunnel address (works only when the tunnel carries traffic), the Kafka door `kafka.ca4.internal:30092` through the tunnel (the name leads to the k3s server's address; it works when the tunnel and the cloud site are both fine), and the gateway's public address on the ordinary internet path, outside the tunnel (tells a broken tunnel from a gone gateway).

## 2. What happens in each failure

| Failure | Keeps running | Degraded | Stops, and how it stops | How it comes back |
|---|---|---|---|---|
| **Tunnel down** (the drill) | the whole cloud site; the producer: it keeps making events and keeps them on its disk | no new event reaches the cloud; Prometheus cannot read the producer; the REST API cannot be called from the laptop | nothing stops. The producer's sends fail, it waits a pause that grows to at most 15 seconds (with some randomness) and opens a new connection each time; after three failures in a row the circuit breaker opens, and the first attempt after each pause is a trial of only 10 events | the tunnel returns; the disk is sent oldest first, beginning with a trial of 10 events and growing 10, 40, 160, 500 (the slow start); the cloud stores each event once (a second copy has the same event id and is dropped) |
| **Gateway machine stopped** (run on 4 December 2026, see below the table) | the cloud site, the producer (same as above) | same as above | the tunnel (WireGuard runs on that machine) | start the machine in AWS (section 3, step 5); its address (an Elastic IP) stays; WireGuard starts at boot and the laptop's keep-alive finds it again by itself (seen: 19 seconds after the start was accepted) |
| **The laptop's internet address changed** (new Wi-Fi, hotspot) | the producer, on its disk | same as above | the tunnel and SSH: the firewall of the gateway lets in the address that was current at the last `make cluster-up` | `make cluster-up` updates the firewall; the tunnel should find itself again within about 25 seconds (the keep-alive interval) |
| **Kafka pod down** | the tunnel, the producer (disk), the other pods | events pile up on the edge disk | nothing can be sent or read for a moment; the producer waits and retries | Kubernetes starts a new `kafka-0` with the same disk; the disk empties |
| **Processor down** | Kafka keeps taking events and confirms them | nothing is stored while it is away | storing; its place in Kafka is saved only after the records are stored | Kubernetes starts a new pod; it reads from where the old one stopped; second copies are dropped |
| **MongoDB down** | Kafka keeps taking events | nothing is stored; REST API pods report "not ready" | the processor stops after a failed batch and does not move its place in Kafka | `mongo-0` returns with its disk; the processor continues |
| **REST API down** | the whole pipeline | the count (`/runs`) and `/stats` cannot be asked | only the questions | Kubernetes starts a new pod (2 pods, so one keeps answering) |
| **Producer container restarted alone** | the spool, on a Docker volume | the run takes longer by the seconds it was away | nothing is lost and nothing is made twice: the run goes on from the sequence number the spool remembers, and what Kafka did not confirm is sent again | automatic (`restart: unless-stopped`) or `make edge-up` |
| **WireGuard container restarted or stopped alone** | the cloud site | the producer **loses its network** (it lives inside that container's network) | the producer's sending | `make edge-down`, then `make edge-up` (the spool volume is kept) |
| **The spool is full** (200,000 events, about 2 hours 47 minutes at 20 events per second) | the cloud site | the producer waits instead of making events | the making of new events, on purpose: events on the disk are never dropped to make room | when the tunnel is back the disk empties and the producer goes on |
| **The k3s server machine stopped** (designed, not run) | the tunnel, the gateway, the producer (disk); the pods on the two worker machines keep running | no new event is stored: Kafka is pinned to this machine, so the Kafka door is closed, and the processor has nothing to read; `kubectl` and every `make` target that talks to the cluster fail (the control plane is on this machine) | the Kafka door and the control plane. The producer's sends fail and it waits and retries, as in the tunnel case | start the machine in AWS (its private address is fixed); k3s starts at boot; Kafka returns with its disk; the edge disk empties |
| **A worker machine stopped** (designed, not run) | the tunnel, Kafka (it is on the server), the producer (disk), the pods on the other two machines | Kubernetes moves the pods that do not need a disk to another machine after its default wait (5 minutes; not timed here). **MongoDB's disk is on the one machine where `mongo-0` first started**: find it with `kubectl -n ca4 get pod mongo-0 -o wide`. If that is the stopped machine, MongoDB is down until it returns | storing: the processor stops after a failed batch and does not move its place in Kafka; the REST API reports "not ready" | start the machine in AWS; MongoDB returns with its disk; the processor continues and drops any second copy. If the machine is gone for good, MongoDB's data goes with it: there is one copy and no backup in this design |
| **The laptop asleep or closed** (expected, not tested) | the whole cloud site | no new events while it sleeps, and the alert `EdgeSiteUnreachable` fires (the cloud cannot tell a sleeping laptop from a cut tunnel) | the producer, with the laptop | wake it; Docker restarts the containers when it is running again (`restart: unless-stopped`); the tunnel finds itself again within about 25 seconds; the producer goes on from the sequence number its spool remembers. `make tunnel-status` shows it |
| **The monitoring stack down: Prometheus, Loki or Grafana** (run on 4 December 2026, see below the table) | the whole pipeline: the tunnel, the producer, Kafka, the processor, MongoDB, the REST API and the autoscaler (it reads metrics-server, not Prometheus) | no alerts, no dashboards, no log search; `make alerts` fails with an error (it does not say "No alert is pending"). `make tunnel-status` and `make smoke` still worked in the test, and `make rest-demo` and the run count do not use the monitoring | nothing stops. No alert says that monitoring is down, but `make health` does (it asks Kubernetes from the laptop and says DEGRADED, monitoring is down), and `make status` shows the pods | `make monitoring-up` (32.5 seconds measured; or `make up`); the history starts empty, because the data lives in the pod. `make monitoring-down` does it on purpose |
| **The whole cloud site gone** (designed, not run) | the edge: the producer keeps making events and keeps them on its disk, for about 2 hours 47 minutes at 20 events per second | no event reaches the cloud; nothing can be asked | the producer waits when its disk is full (nothing is dropped). Everything that the cloud had stored is lost: there is no copy of Kafka or MongoDB outside the cluster | `make deploy` makes a new, empty site (4 minutes 58 seconds measured, from a clean clone); what is on the edge disk is sent. An earlier run can be made again under the same run name, because the events come from the dataset (not tried) |

**What was seen when Kafka, MongoDB and the monitoring were stopped on purpose** (4 December 2026, third site, the edge site running and a run of events going on; the saved output is in `evidence/`):

- **Kafka** (`make kafka-down`, a run of 3,000 events). At the first look, about a minute after the stop, the probe said `CLOUD SITE`: 208 events had been confirmed, 2,792 waited on the edge disk and the circuit breaker was open. `make health` said DEGRADED with three findings, and `make alerts` showed `EdgeBacklogGrowing` firing, with the pointer to section 4. After `make kafka-up` the producer reconnected and the breaker closed 0.42 seconds later; the cloud site held 3,000 of 3,000 events, none missing (`kafka-down-health.txt`, `kafka-down-tunnel-status.txt`, `kafka-down-alerts.txt`, `kafka-down-breaker-log.txt`, `kafka-down-rest-demo.txt`).
- **MongoDB** (`make mongo-down`, a run of 9,000 events). `make health` said DEGRADED with four findings, two of them worded wrongly (fixed afterwards). `make alerts` said "No alert is pending or firing" while 6,366 events waited in Kafka: `CloudNotStoring` cannot see a stopped MongoDB, because the processor's own numbers go away with it. `make mongo-up` took 12.1 seconds, and after the processor had caught up the cloud site held 9,000 of 9,000 events (`mongo-down-health.txt`, `mongo-down-alerts.txt`, `mongo-down-queries.txt`, `mongo-down-pods.txt`, `mongo-up-pods.txt`, `mongo-down-rest-demo.txt`). The gap was closed with the alert `EventsWaitingInKafka` (section 5). In the second test (3,000 events) that alert fired with 2,794 events waiting, `make health` said DEGRADED with three findings and the corrected wording, no alert was pending or firing 74 seconds after that reading (after `make mongo-up`), and the cloud site held 3,000 of 3,000 events (`mongo-retest-health.txt`, `mongo-retest-alerts.txt`, `mongo-retest-lag.txt`, `mongo-retest-alerts-after-up.txt`, `mongo-retest-rest-demo.txt`).
- **The monitoring** (`make monitoring-down`, a run of 6,000 events). `make health` said DEGRADED with one finding, the pods of the pipeline stayed ready, the number of stored flows kept growing and `make smoke` passed; `make alerts` failed with "timed out waiting for the condition". `make monitoring-up` took 32.5 seconds; the history of Prometheus starts empty; the cloud site held 6,000 of 6,000 events (`monitoring-down-health.txt`, `monitoring-down-smoke.txt`, `monitoring-down-tunnel-status.txt`, `monitoring-down-alerts.txt`, `monitoring-down-rest-demo.txt`).

**What was seen when the gateway machine was stopped on purpose** (the evening of 4 December 2026, central time, 23:54 to 23:59; third site; a run of 9,000 events going on; the saved output is in `evidence/`). The machine was stopped with `aws ec2 stop-instances` and started again with `aws ec2 start-instances` (section 3, step 5 has the start command; the two times are in `gateway-test-times.txt`).

- **While it was stopped** (two minutes after the stop). The probe said `GATEWAY OR INTERNET`. `make health` said DEGRADED with two findings: the gateway does not answer, and the circuit breaker is open. 2,600 events waited on the edge disk and none was lost. `make alerts` showed `EdgeSiteUnreachable` firing, with the pointer to section 3 (`gateway-down-health.txt`, `gateway-down-tunnel-status.txt`, `gateway-down-alerts.txt`, `gateway-down-breaker-log.txt`).
- **After the start.** The machine had been stopped for 2 minutes 57 seconds when the start was accepted. Nothing else was done on the laptop or in the cloud. 19 seconds after the start was accepted the producer was connected to Kafka again, and the circuit breaker closed 0.36 seconds later (after 14 failures in a row). Two minutes after the start `make health` said OPERATING (`gateway-up-health.txt`, `gateway-up-tunnel-status.txt`), and the cloud site held 9,000 of 9,000 events, none missing (`gateway-down-rest-demo.txt`).

## 3. Tunnel down

This is the section the alert `EdgeSiteUnreachable` points to (Prometheus cannot read the producer through the tunnel for 15 seconds). It is also the failure that `make drill-tunnel` causes on purpose (section 6).

1. **Look.** `make tunnel-status`. Note "tunnel handshake" (it says `NONE` when the tunnel is down), the probe verdict, and "waiting on disk": that number is the events that wait for the tunnel and how old the oldest is. Nothing is lost while it grows. Then `make alerts`: it prints what Prometheus in the cloud site has pending or firing. `EdgeSiteUnreachable` shows `firing` with an `action` line that points to this section (the four drills saw it firing 23 to 28 seconds after the cut; by its rule it is `pending` for the first 15 seconds). It asks Prometheus through the SSH forward, not through the tunnel, so it works while the tunnel is cut.
2. **Verdict `TUNNEL`: bring the tunnel up.** `make tunnel-up` (it runs `wg-quick up wg0` inside the WireGuard container). Wait 30 seconds and run `make tunnel-status` again: the handshake should be a few seconds old and "connected to Kafka = yes". Never stop or restart the WireGuard container for this (the producer lives in its network); section 8 says what to do if it happened.
3. **The tunnel is up but nothing passes.** On the gateway: `ssh -i .secrets/ca4-key ubuntu@<the gateway's public address> sudo wg show` (the address: `terraform -chdir=infra/terraform output -raw gateway_public_ip`). A working tunnel shows the laptop as a peer with a recent "latest handshake". If the peer is missing, the laptop's key on the gateway is not the laptop's key now: run `make cluster-up` (it writes the laptop's public key to the gateway again).
4. **Verdict `GATEWAY OR INTERNET`: is the laptop online?** Open any web page. If it is, ask Terraform for the address the firewall lets in: `terraform -chdir=infra/terraform output admin_cidr_in_use`. If it is not your address any more, run `make cluster-up`; Terraform changes only the firewall rules, and the tunnel and SSH should work again within about 25 seconds (the keep-alive interval).
5. **Is the gateway machine running?** AWS console, EC2, the instance named `ca4-gateway`. If it is stopped, start it: in the console, or from the laptop with the command below, which finds the instance by its tags (it is the command that was used in the test of 4 December 2026; `stop-instances` with `Values=running` stops it). The Elastic IP stays the same, so the laptop's configuration stays valid, and WireGuard starts at boot: in the test the producer was connected to Kafka again 19 seconds after the start was accepted, with nothing else done.

   ```
   aws ec2 start-instances --region us-east-2 --no-cli-pager --instance-ids $(aws ec2 describe-instances --region us-east-2 --no-cli-pager --filters Name=tag:Project,Values=CS5287-CA4 Name=tag:Role,Values=gateway Name=instance-state-name,Values=stopped --query 'Reservations[].Instances[].InstanceId' --output text)
   ```
6. **After it is back.** `make tunnel-status`: "waiting on disk" falls to 0 and "confirmed by Kafka" rises. The alert clears at the next successful scrape of the producer (within about 10 seconds). Then section 7.

## 4. Kafka not accepting events

This is the section the alert `EdgeBacklogGrowing` points to (more than 500 events wait on the edge disk for 30 seconds while the tunnel is up). It clears by itself when Kafka accepts events again.

1. `make tunnel-status`: with the verdict `CLOUD SITE` the Kafka door does not answer. With `OK` Kafka answers but is slow or refuses the batches.
2. `make edge-logs` shows why the producer did not get confirmations: the line "Kafka did not confirm a batch: the events stay on the disk and are sent again" carries the reason (a timeout, a TLS error, the broker's answer).
3. `make status` and `make diagnose` (read-only) say which pod is not ready and why; `kubectl -n ca4 logs kafka-0 -c kafka` is Kafka's own log. Kafka runs as one pod on the k3s server machine (the node port 30092 reaches it only there), so a pod that is not running there means no door.
4. A TLS error that names `kafka.ca4.internal` or `api.ca4.internal` means the certificate does not carry that name. The setup Job puts both in (`EDGE_ACCESS_NAMES` in `bootstrap/job.yaml`, the same two names as `kafka_name` and `api_name` in `infra/config.yml`); a stack that was set up before the value was written needs `make down` and `make up`.
5. An error that the producer cannot resolve `kafka.ca4.internal` (or `make edge-up` stopping with "the names do not lead to the server") is not a cloud problem. The two names are hosts entries of the tunnel container, and the producer shares that container's network. Look at what the producer sees with `docker exec ca4-edge-producer cat /etc/hosts`: both names must be there, with the server's private address (`terraform -chdir=infra/terraform output -raw server_private_ip`). If they are missing or show an old address, `make edge-down` and then `make edge-up` writes them again from `infra/config.yml`. If they are in that file and the producer still cannot resolve them, the producer's file is not the tunnel container's file: Docker does not share it the way this folder assumes. That is a defect of this folder, not of the cloud site (README section 8 lists it as untested), and the first deployment is where it shows.

## 5. Events arrive but are not stored

This is the section that two alerts point to. `EventsWaitingInKafka`: more than 500 events have waited in Kafka for the processor for a minute, because the processor is down or restarting or MongoDB is down. It reads Kafka's own numbers, so it works when the processor has none: a processor that is not ready is not listed by its Service, and Prometheus then reads nothing from it. `CloudNotStoring`: the producer's events are confirmed by Kafka, but a processor that is running stores nothing for a minute. The tunnel is not the problem; the cloud site is.

1. `make diagnose`: for each pod that is not ready, its state, its events and the end of its log.
2. `make logs`: the end of the processor's log. "The batch was not stored" means MongoDB did not accept the records; look at MongoDB first (`kubectl -n ca4 describe pod mongo-0`).
3. Nothing is lost meanwhile: the processor saves its place in Kafka only after the records are stored, and Kafka keeps the events. When the processor works again it stores what it missed. If a batch was stored twice, the second copy is dropped (counted in `processor_duplicates_total`).

## 6. The failure drill: `make drill-tunnel`

The drill is the failure CA4 asks for, done on purpose and measured. It starts a new run, lets events flow, cuts the tunnel (`wg-quick down wg0` inside the WireGuard container), keeps it down (default 180 seconds), brings it back, and asks the cloud site whether every event arrived exactly once. While it runs, a line every 5 seconds shows the tunnel, the producer's connection to Kafka, how many events were made and confirmed, and how many wait on the edge disk.

```
make drill-tunnel
make drill-tunnel DRILL_ARGS="--outage 600"
```

What a good result shows (the names are the lines of the CHECKS block of its output):

- the tunnel was really cut, and the producer noticed that Kafka was gone;
- the probe pointed at the tunnel (verdict `TUNNEL`), and the alert `EdgeSiteUnreachable` fired within about 30 seconds;
- the events made during the outage were all on the edge disk when the tunnel came back, and Kafka confirmed nothing while the tunnel was down;
- after the restore the producer reconnected, the disk emptied, and the alert cleared;
- **the cloud site holds every event, exactly once**: `GET /runs/<run>?expected=N` says `complete: true`, `missing_count: 0`.

It saves its output as `evidence/drill-tunnel-<run>.txt` (and `.json`). If it stops half way, it brings the tunnel back up before it ends. It passed on the real sites on 1, 2 and 4 December 2026; the saved output is in `evidence/`.

The longest cut was 10 minutes (`make drill-tunnel DRILL_ARGS="--outage 600"`, 13,600 events at 20 per second, 4 December 2026). The tunnel was down for 604 seconds; the producer noticed after 11 seconds that Kafka was gone; `EdgeSiteUnreachable` fired 23 seconds after the cut and cleared 5 seconds after the restore; 12,063 events waited on the edge disk at the end (the oldest for 603 seconds). After the restore the handshake came back after 5 seconds, the Kafka connection after 21 seconds and the edge disk was empty after 59 seconds. The cloud site held 13,600 of 13,600 events, none missing, and dropped 4 second copies (`drill-tunnel-drill-1205-052313.txt`). The circuit breaker opened on the third failure in a row, there were 38 failures in a row before Kafka confirmed a trial, and it closed 2.19 seconds after the producer reconnected (`drill-600-breaker-log.txt`).

## 7. Prove that it is healthy again

After any fix, in this order:

1. `make tunnel-status`: both containers running, a fresh handshake, probe `OK`, "connected to Kafka = yes", "waiting on disk" 0 (or falling).
2. `make status`: every pod `Running` and ready, every Job `Completed`.
3. `make smoke`: one tagged event goes from the edge, through the tunnel, Kafka, the processor and MongoDB, and comes back from the REST API (also through the tunnel).
4. `make rest-demo`: the documented REST endpoint and the count of the current run (`complete: true` when the run has ended and the disk is empty).
5. `make tunnel-proof`: the tunnel carries traffic, TLS and the REST API work through it, and nothing else reaches the cloud site from outside.

## 8. Manual steps

| What you want | Command |
|---|---|
| cut the tunnel by hand (the drill, by hand) | `make tunnel-down` |
| bring it back | `make tunnel-up` |
| see which alerts Prometheus has pending or firing (works while the tunnel is cut) | `make alerts` |
| stop Kafka on purpose, and bring it back (the disk is kept; the producer keeps its events; the probe should say `CLOUD SITE`; after about a minute `EdgeBacklogGrowing`) | `make kafka-down`, `make kafka-up` |
| stop the gateway machine on purpose, and start it again (the tunnel stops and the edge keeps its events; the probe should say `GATEWAY OR INTERNET`; it comes back by itself after the start) | `aws ec2 stop-instances` and `aws ec2 start-instances`, with the instance that has the tags `Project=CS5287-CA4` and `Role=gateway` (the start command is in section 3, step 5) |
| check that the Kafka door refuses a client that shows no certificate (two connections through the tunnel, one with the laptop's certificate and one without) | `docker exec -i ca4-edge-producer python - < scripts/check-no-client-cert.py` (it ends with `RESULT: PASS` or `RESULT: NOT AS EXPECTED`) |
| stop MongoDB on purpose, and bring it back (the disk is kept; nothing is stored meanwhile; `make health` says DEGRADED; after about 2 minutes `EventsWaitingInKafka`) | `make mongo-down`, `make mongo-up` |
| stop Prometheus, Loki and Grafana on purpose, and bring them back (the pipeline does not use them; `make alerts` fails meanwhile) | `make monitoring-down`, `make monitoring-up` |
| start a new run of events | `make edge-run RUN=name TOTAL=6000 RATE=20` |
| follow the producer's log | `make edge-logs` |
| the producer's numbers on this computer | `http://127.0.0.1:8001/metrics` (events made, confirmed, on disk) |
| stop the edge site and keep the events on disk | `make edge-down` |
| stop the edge site and delete the events on disk too | `make edge-down EDGE_DOWN_ARGS=--wipe` |
| start the edge site again (after a restart of the laptop, or of Docker) | `make edge-up` (the run continues; the spool volume is kept) |
| the WireGuard container was restarted alone, and the producer has no network | `make edge-down`, then `make edge-up` |
| open or close the SSH forward for `kubectl` | `make admin-up`, `make admin-down` |
| the whole thing away, with a scan of AWS for leftovers | `make destroy` |

## 9. What was not tested

- **What ran on a real cloud site, and what did not.** On 1, 2 and 4 December 2026 (three sites, built one after the other) Terraform, Ansible, Docker, WireGuard, Kafka and Kubernetes ran for real, and the drill in section 6 passed on each; README section 8 lists what ran. Everything ran on one network and one Mac.
- **Which WireGuard the laptop uses.** The tunnel container uses the kernel's WireGuard when Docker Desktop's kernel has it, and otherwise the program `wireguard-go` (its log line says "kernel" or "userspace"). On this Mac the log said "kernel"; the `wireguard-go` fallback was not run. If `make edge-up` stops with "no WireGuard handshake in 60 seconds", `docker logs ca4-edge-wg` says why.
- **A machine of the cluster failing, and the whole cloud site lost.** The rows of section 2 for the server machine, a worker machine, the laptop asleep and the whole cloud site say what should happen, from how the parts are built, and none was run. The gateway machine was tested (4 December 2026, below the table of section 2): it was stopped for about 3 minutes and the tunnel came back by itself. That row rests on the test and on the Ansible role, which turns on `wg-quick@wg0` at boot and keeps IP forwarding in a file under `/etc/sysctl.d`. A gateway that is lost, not only stopped, and a stop that lasts hours were not tried.
- **A crash instead of a clean stop.** `make kafka-down`, `make mongo-down` and `make monitoring-down` were run on a real site on 4 December 2026 (section 2), but each stops the part in an orderly way, with `kubectl scale` to zero, and the gateway was stopped as a machine, not crashed. A pod killed in the middle of a write, a pod killed for lack of memory and a disk that fills up were not tried. CA3 deleted a pod of each, without an edge site attached.
- **The autoscaler under a load made for it in CA4.** The manifest is CA3's, and CA3's test scaled the processor up and down; CA4 did not repeat it. On the third site it scaled by itself: four times from 1 pod to 2 and four times back to 1 in 7 hours 33 minutes (`evidence/hpa-events.txt`). The events say only that the CPU was above or below the target; I did not look at what caused each one (most likely the processor catching up after a stop), and 3 pods were never reached in that list.
- **A wrong health signal** (a probe that says "not ready" when the part is fine): not tried; design.md, section 12, says what it could do.
- **A bad change and going back** to the old version (`VERSION` and the image lines, then `make up`): not tried.
- **Docker sharing the tunnel container's hosts file with the producer.** This is how the names `kafka.ca4.internal` and `api.ca4.internal` reach the producer. It worked on all three deployments (Docker Desktop for Mac); `make edge-up` checks it straight away and stops with a message if it does not hold (section 4, step 5).
- **Why this design and not another** (an overlay network, or the edge writing to S3), what happens with a second edge, and the cost of data that crosses the boundary: [`design.md`](design.md). It is reasoning plus a few measured numbers, not tests.
- **The laptop's address changing** during a run, and the laptop sleeping during a run.
- **A full spool** on a real disk (the unit tests fill a small spool; nobody waited 2 hours 47 minutes).
- **One verdict of `make health`.** The four verdicts of the probe (`OK`, `TUNNEL`, `CLOUD SITE`, `GATEWAY OR INTERNET`) were all seen on the real sites. STOPPED (the edge containers not running, or a full spool) was not.
- **The alert `CloudNotStoring`, and an outage longer than 10 minutes.** `EdgeBacklogGrowing` and `EventsWaitingInKafka` fired in the hand tests of 4 December 2026. `CloudNotStoring` never did: it needs a processor that is running and stores nothing, and nothing made that happen. The longest outage was 604 seconds.
- **A source other than the tunnel being refused at the Kafka door** by the NetworkPolicy `kafka-external-ingress`. From outside the VPC the proof shows that nothing answers; a different source inside the VPC was not tried. What was tried is the other lock of that door: Kafka refuses a client that shows no certificate (section 8; `evidence/kafka-no-client-cert.txt`).
- **Two failures at once**, for example the tunnel down while a pod restarts.
- **Rotating a WireGuard key** or a certificate. The laptop's private key never leaves the laptop and the gateway's never leaves the gateway; replacing either needs the other side's configuration to change, which was not tried.
- **Monitoring from outside the cloud.** Prometheus runs in the cloud site, so when the whole cloud site is gone no alert fires; the probe (`make tunnel-status`) on the laptop is the outside view. A watcher in another cloud was considered and left out.

## 10. Bring-up from nothing

For a person who has this folder, the tools that README section 4 lists, and AWS credentials, and has nothing running.

1. `make deploy`. It builds the cloud site (Terraform, then Ansible), applies the stack, starts the edge site and runs the proof. It takes about 5 minutes (4 minutes 58 seconds measured once, from a clean clone). Every step is safe to run again.
2. If it stops, the last lines say which step failed. `make cluster-up` is the machines and the network (read Terraform's last lines); `make up` is the stack (`make diagnose` says which pod is not ready and why); `make edge-up` is the tunnel and the producer (`make tunnel-status`, and section 4, step 5). Fix the cause and run `make deploy` again: it carries on from what exists, it does not start over. README section 9 lists the usual causes.
3. Prove that it is healthy: section 7.
4. From here the cloud site costs money by the hour, until section 11.

## 11. Tear-down

1. `make destroy`. It stops the edge containers and deletes the events on the edge disk, deletes the stack, destroys the machines and the network (about 12 minutes), and ends with a scan of AWS that must say `RESULT: CLEAN` (it did after each of the three sites: `evidence/first-site/destroy-scan.txt`, `evidence/second-site/destroy-scan.txt`, `evidence/destroy-scan.txt`).
2. If the scan lists something, it is a leftover that costs money. Run `make destroy` again. If something is still listed that Terraform does not know, delete it in the AWS console, then run `make scan` until it says `RESULT: CLEAN`. `make scan` can be run alone at any time.
3. To keep the events that wait on the edge disk, run `make teardown` instead: it removes the cloud site and scans, and leaves the edge containers and their disk alone.
4. Nothing that costs money is left on the laptop. The laptop's two keys and the files in `.secrets/` stay; they hold no AWS resource.

## 12. Is it healthy? `make health`

When you do not know what broke, or you want to know whether a failure is over, run `make health`. It takes about 10 seconds, because it reads the number of stored flows twice, 5 seconds apart.

It asks six routes, and each one is taken from outside the thing it watches. None of them needs Prometheus, Loki or Grafana, so it also answers when the monitoring is down. (On Nov 12 the professor said that one signal is fragile and that something must watch the watcher with a different signal; on Dec 3 he asked what happens when the monitoring goes down. Prometheus cannot say that Prometheus is down.)

| Route | What it asks | Where |
|---|---|---|
| 1 | are the two edge containers running | Docker on the laptop |
| 2 | how old is the last WireGuard handshake | the tunnel container |
| 3 | the probe of section 1: the tunnel, the Kafka door and the gateway outside the tunnel | the producer container |
| 4 | the producer's own numbers: connected to Kafka, events waiting on the disk, the circuit breaker | `127.0.0.1:8001/metrics` on the laptop |
| 5 | the REST API through the tunnel: `/health`, `/ready` (MongoDB behind it), and the number of stored flows twice, 5 seconds apart, while events flow | the tunnel |
| 6 | which pods are ready: the pipeline (kafka, mongo, processor, restapi) and, apart from it, the monitoring (prometheus, grafana, loki, alloy and the two exporters) | Kubernetes, through the SSH forward |

The verdict is the worst of the findings. The three words are the professor's three answers of Nov 12 (operates, runs degraded, shuts down gracefully):

| Verdict | Meaning | Examples |
|---|---|---|
| OPERATING | every signal is fine | |
| DEGRADED | the pipeline still does its job and no event is lost, but something does not work; the line says what, and what to type | the tunnel is cut (the events wait on the edge disk); Kafka, MongoDB or the processor is down (the events wait in Kafka or on the disk); the monitoring is down (no alerts or dashboards, events still flow); the circuit breaker is open; the stored number does not grow while events flow |
| STOPPED | no event is made or kept | the edge containers are not running; the spool is full (the producer waits, nothing is dropped) |

A route that cannot be asked (for example Kubernetes, when the SSH forward cannot be opened) is shown with a `?` and does not change the verdict; the other routes still answer. `make health HEALTH_ARGS="--strict"` exits with an error unless the verdict is OPERATING (for scripts), and `HEALTH_ARGS="--save evidence/health.txt"` saves the text.

`make egress` shows what the tunnel carried since it came up, by direction (WireGuard's counters on the laptop). The cloud site's data **out** is what AWS bills; the data **in** is free. The events travel in; only small answers travel out; Kafka is in one site, so no broker traffic crosses the boundary (design.md section 5).

**What was run:** the verdict rules, the reading of Kubernetes's answer and the egress numbers against made-up signals (`tests/test_health.py`), and on 4 December 2026 `make health` on the third site: OPERATING (`evidence/health.txt`, and again `evidence/gateway-up-health.txt`), and DEGRADED with the cause named in five situations: the tunnel cut (`health-degraded.txt`), the gateway machine stopped (`gateway-down-health.txt`), Kafka stopped (`kafka-down-health.txt`), MongoDB stopped, twice (`mongo-down-health.txt`, and `mongo-retest-health.txt` after the wording of two findings was corrected) and the monitoring stopped (`monitoring-down-health.txt`). **Not seen on a real site:** the verdict STOPPED (the edge containers not running, or a full spool).
