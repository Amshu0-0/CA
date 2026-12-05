# CA4: the intrusion-detection pipeline on two sites, joined by one WireGuard tunnel

## Overview

**Demo video:** https://youtu.be/q9CzaNYIVP4

**Integrity Packet:** [`integritypacket.md`](integritypacket.md) (what I claim, the evidence for each claim, the assumptions, the failures that I found and fixed, the risks that remain). **AI guidance log:** [`ai-guidance-log.md`](ai-guidance-log.md) (each piece of the AI's advice with the official page to read, what was tested and what was not, and where the AI was wrong).

CS5287 Cloud Computing, CA4 (Multi-Hybrid Cloud, individual). CA3 ran the whole pipeline in one Kubernetes cluster on AWS. CA4 splits it into two sites. The **cloud site** is that cluster (k3s on AWS: Kafka, the processor, MongoDB, the REST API, and the monitoring). The **edge site** is a laptop with Docker, and it runs the producer. One site-to-site **WireGuard** tunnel joins them.

The point of CA4 is what happens when the tunnel breaks. The producer writes every event to a spool on the laptop's disk first and removes it only after Kafka has confirmed it. While the tunnel is down the producer keeps making events and keeps them on disk; when the tunnel is back it sends them, oldest first. Every event has a name (`run name` + number), MongoDB keeps one document per name, and the REST API can answer "did every event of this run arrive, exactly once?" with `GET /runs/<run>?expected=N`. The failure drill (`make drill-tunnel`) cuts the tunnel for minutes and checks that answer. Everything is code in this folder; nothing is created by hand.

**The state of this folder.** Both sites were built and run for real, three times. The first cloud site (1 December 2026) went through every step of section 4, including a cut of the tunnel for about 3 minutes after which the cloud site held all 5,200 events exactly once. It was destroyed afterwards, and a scan of AWS (us-east-2) found nothing left. The second site (2 December 2026) was built from a clean clone of the repository with `make deploy` in 4 minutes 58 seconds; `make smoke`, `make verify` and a second `make cluster-up` (no change on any of the four machines) passed on it, and the failure drill was run again on it with the corrected report: the tunnel was down for 182 seconds and the cloud site held all 5,200 events exactly once. The third site (4 December 2026, `make deploy` in 4 minutes 10 seconds) was used for the tests that came after. It ran the failure drill again, with the circuit breaker seen opening and closing, and `make health` and `make egress`. Kafka, MongoDB and the monitoring stack were stopped on purpose while the edge site ran. The tunnel was cut for 10 minutes (604 seconds, 13,600 events): the cloud site held all of them exactly once, and for the first time on a real site the rule that drops a second copy ran (it dropped 4). The gateway machine was stopped for about 3 minutes and started again: the tunnel was back by itself 19 seconds after the start, and all 9,000 events of that run were stored once. And the Kafka door was shown to refuse a client that has no certificate. The third site was destroyed afterwards, and the scan of AWS (us-east-2) found nothing left (`evidence/destroy-scan.txt`). Everything ran on one network and one Mac; section 8 lists what was run and what was not. The saved output of the commands is in `evidence/`. A note on dates: this folder gives dates in central time, and the saved files show UTC, six hours ahead, so a test of the evening of 4 December has the date 5 December inside its file.

| CA4 requirement | Where it is shown |
|---|---|
| Topology with two or more sites, extending the earlier stack | section 1; section 7 lists what changed |
| One connectivity model, with configuration snippets, verification steps and a documented REST endpoint (location, access path, security controls) | sections 2 and 3 |
| The other ways to do it, the trade-offs, the limits (scalability, the one gateway, the cost of data that crosses the boundary), encryption; scaling, what happens when monitoring is down, control and telemetry and data, the cost levers, and the professor's points from class one by one (section 13) | [`design.md`](design.md) |
| Deployment on each site: multi-arch or mirrored images, parameterized settings, one script or Makefile | section 4; section 10 says which folders belong to which site |
| One failure drill, with a video of at most 4 minutes, and a runbook (failure recovery in sections 1 to 9, bring-up in section 10, tear-down in section 11) | section 5 and [`runbook.md`](runbook.md) |
| Architecture diagram with CIDRs, gateways and tunnels | section 1 |
| Deviations from CA2 | section 7 |
| Integrity Packet, with the AI guidance log | [`integritypacket.md`](integritypacket.md) and [`ai-guidance-log.md`](ai-guidance-log.md) |

## 1. Architecture

```mermaid
flowchart LR
  subgraph EDGE["EDGE SITE: the laptop, Docker network 10.30.0.0/24"]
    PR["producer container<br/>spool on disk first<br/>numbers on port 8001"]
    WG["wg container<br/>wg0 10.99.1.2/30"]
    ADM["administrator<br/>kubectl to 127.0.0.1:16443"]
    PR --- WG
  end

  subgraph CLOUD["CLOUD SITE: AWS us-east-2, VPC 10.20.0.0/16, subnet 10.20.1.0/24"]
    GW["gateway 10.20.1.5 (Elastic IP)<br/>wg0 10.99.1.1/30<br/>forwards, source/dest check off"]
    SV["k3s server 10.20.1.10<br/>node port 30092 to Kafka 9095 (mutual TLS)<br/>node port 30080 to REST 8443 (HTTPS, login)"]
    AG["k3s agents 10.20.1.11 and 10.20.1.12<br/>processor, MongoDB, monitoring"]
    GW -->|"VPC route 10.99.1.0/30 to the gateway"| SV
    SV --- AG
  end

  WG <-->|"WireGuard tunnel, UDP 51820<br/>10.99.1.0/30, MTU 1380<br/>AllowedIPs 10.99.1.1/32, 10.20.1.0/24"| GW
  ADM -.->|"control path: SSH 22, admin address only, to server 6443"| SV
```

The producer container has no network of its own: it lives inside the `wg` container's network, so everything it sends to `10.20.0.0/16` goes through the tunnel and nothing else does.

**Two paths, and only two ways in.**

| Path | Used by | How | Open to the internet? |
|---|---|---|---|
| **Data path** | the edge producer, Prometheus (reading the producer), the REST calls | WireGuard tunnel, then the VPC route to the node ports | only the UDP port of the tunnel, and only from the administrator's address |
| **Control path** | `kubectl`, `make up`, the tests | an SSH forward to the Kubernetes API (port 6443 is **not** open) | only SSH (22), only from the administrator's address |

**The address plan** (every value is written once, in [`infra/config.yml`](infra/config.yml)):

| What | Range or address |
|---|---|
| Cloud VPC | `10.20.0.0/16` |
| Cloud subnet | `10.20.1.0/24`: gateway `.5`, k3s server `.10`, agents `.11` and `.12` (fixed, so the certificates and the routes can name them) |
| Tunnel | `10.99.1.0/30`: gateway `10.99.1.1`, laptop `10.99.1.2`, MTU 1380 |
| Edge site (the Docker network of the two containers) | `10.30.0.0/24` |
| Inside k3s | pods `10.42.0.0/16`, services `10.43.0.0/16` (k3s defaults) |

`make verify` checks that these ranges do not overlap, and that every file that repeats one of them (the firewall rules, two NetworkPolicies, Prometheus, the Kafka manifest, the certificate Job) says the same thing.

**Names, not addresses.** The software never holds the address of a machine. Kafka tells its clients to connect to `kafka.ca4.internal:30092`; the certificates carry the DNS names `kafka.ca4.internal` and `api.ca4.internal`; the producer, the probe and the REST calls use those names. A name becomes an address in exactly one place: the two `extra_hosts` lines that `docker compose` gives the tunnel container, made by `make edge-up` from [`infra/config.yml`](infra/config.yml). `make verify` fails if the address of the gateway or of a cluster machine shows up anywhere in the software layer. The ranges and the two tunnel addresses are still written in the firewall, the policies and Prometheus, because those need a range; [`design.md`](design.md), section 6, lists every such place and why.

## 2. Connectivity model: site-to-site VPN (WireGuard)

**Why WireGuard.** It is one small, key-based tunnel; the cloud end is one Ubuntu machine with a short configuration file; there is no certificate authority to run for it. It gives the laptop a real routed network (`10.20.1.0/24` is simply reachable), so Kafka, HTTPS and Prometheus use it unchanged. A bastion with SSH tunnels would have needed one forward per service. An overlay network (Headscale, ZeroTier) would also do it, and would be the better choice from about three edge sites on; for one laptop it is more parts than the job needs. [`design.md`](design.md), sections 2 and 3, set the options side by side and say what the choice gives up.

**Cloud end** ([`infra/ansible/roles/wg_gateway/templates/wg0.conf.j2`](infra/ansible/roles/wg_gateway/templates/wg0.conf.j2), written by Ansible; the private key is made on the gateway and never leaves it):

```ini
[Interface]
Address = 10.99.1.1/30
ListenPort = 51820
MTU = 1380
PrivateKey = <made on the gateway, never copied>
PostUp = iptables -A FORWARD -i %i -j ACCEPT || true; iptables -A FORWARD -o %i -j ACCEPT || true; iptables -t mangle -A FORWARD -p tcp --tcp-flags SYN,RST SYN -j TCPMSS --clamp-mss-to-pmtu || true
PostDown = (the same three rules, with -D in place of -A)

[Peer]
PublicKey = <the laptop's public key>
AllowedIPs = 10.99.1.2/32
```

**Edge end** (`make edge-config` writes `.secrets/edge/wg0.conf`, which Git ignores; the function is `wg_conf` in [`scripts/edge.py`](scripts/edge.py)):

```ini
[Interface]
PrivateKey = <made on the laptop by make edge-keys, never copied>
Address = 10.99.1.2/30
MTU = 1380

[Peer]
PublicKey = <the gateway's public key>
Endpoint = <gateway-public-ip>:51820
AllowedIPs = 10.99.1.1/32, 10.20.1.0/24
PersistentKeepalive = 25
```

`AllowedIPs` is the whole routing policy of the laptop: only the gateway and the cloud subnet go through the tunnel, and the rest of the laptop's traffic does not. The keep-alive lets the tunnel find itself again after a break without anybody restarting it.

**The route back.** The VPC route table has one extra route, `10.99.1.0/30` to the gateway's network interface ([`infra/terraform/network.tf`](infra/terraform/network.tf)). The gateway has `source_dest_check = false` and IP forwarding on, so it can pass packets that are not addressed to it. That is all it takes for the replies of the node ports, and Prometheus reading the producer, to find their way into the tunnel.

**Security controls on the data path**

| Layer | Control |
|---|---|
| AWS firewall | the node ports `30092` (Kafka) and `30080` (REST) accept only the source `10.99.1.0/30`; the Kubernetes API accepts nobody from the internet; SSH and the WireGuard UDP port accept only the administrator's address (`admin_cidr: auto`) |
| WireGuard | public-key authentication of both ends; a packet from anybody without the key gets no answer at all |
| Kubernetes | the NetworkPolicy `kafka-external-ingress` lets only `10.99.1.0/30` reach the Kafka pod (port 9095), on top of the default deny of CA3; Prometheus may reach only `10.99.1.0/30` port 8001 outside the cluster |
| Kafka | mutual TLS: the broker accepts only a client certificate that the stack's own authority signed, and the laptop checks that the broker's certificate names `kafka.ca4.internal`. Shown by `scripts/check-no-client-cert.py`: through the tunnel a client with the laptop's certificate was accepted and a client with none was refused (`evidence/kafka-no-client-cert.txt`) |
| REST API | HTTPS only, an HTTP basic login on every path except `/health` and `/ready`, a read-only MongoDB account |

**Verification steps.** `make tunnel-proof` runs them in this order and saves the output in `evidence/tunnel-proof.txt`:

1. the tunnel as `wg show` sees it (the handshake, the bytes; no private key is shown);
2. the routes inside the edge network: only the gateway and the cloud subnet use the tunnel;
3. the probe: three plain connection tests (the gateway's tunnel address, the Kafka door through the tunnel, the gateway's public address outside the tunnel) and one verdict;
4. a mutual TLS handshake with the Kafka door through the tunnel, and the names in the broker's certificate;
5. the REST API through the tunnel: `/health` without a login, `/stats` with the login;
6. the same cloud addresses from this computer **outside** the tunnel: the Kubernetes API, the REST node port and the Kafka node port must not answer, and SSH must.

A seventh check is run by hand: `docker exec -i ca4-edge-producer python - < scripts/check-no-client-cert.py` makes two connections to the Kafka door through the tunnel, one that shows the laptop's certificate and one that shows none, and says `RESULT: PASS` when the first is accepted and the second is refused.

## 3. The documented REST endpoint

| | |
|---|---|
| **Location** | the cloud site: Service `restapi` in the namespace `ca4`, node port `30080` on the k3s server (`10.20.1.10`), pod port `8443` |
| **Access path** | edge laptop, through the WireGuard tunnel, through the VPC route, to `api.ca4.internal:30080`; the name leads to the server's address (`make rest-demo` makes the calls from the edge container) |
| **Security controls** | HTTPS only (a certificate of the stack's own authority, with the name `api.ca4.internal` among its names); an HTTP basic login on every path except `/health` and `/ready`; the AWS firewall opens the node port to the tunnel range only; the NetworkPolicy `restapi-ingress`; the API reads MongoDB with a read-only account |

| Path | What it returns |
|---|---|
| `GET /health`, `GET /ready` | liveness, and readiness (MongoDB answers); no login |
| `GET /stats` | how many flows are stored |
| `GET /alerts` | up to 50 flows whose label is not BENIGN |
| `GET /events/<trace_id>` | one tagged event (the smoke test) |
| `GET /runs/<run_id>?expected=N` | **new in CA4:** did every event of a run arrive, exactly once? `complete: true` only when the stored sequence numbers are exactly `1..N`; otherwise it lists the first missing ones |

## 4. How to run it

**You need** on the laptop: Terraform (1.6 or newer), Ansible, `kubectl`, `ssh`, Docker Desktop (running), `python3` with PyYAML, and AWS credentials that Terraform can use (the same ones as CA3). Only `make verify` and `make test` need extra Python packages (PyYAML, pytest and the ones in `tests/requirements.txt`); if your `python3` lacks them, make a virtual environment, install `tests/requirements.txt` into it, and run for example `make verify PYTHON=$HOME/venv-ca4/bin/python`. The three images of the cloud site are built by GitHub Actions ([`.github/workflows/ca4-images.yml`](../.github/workflows/ca4-images.yml)); after the first run of that workflow, make the three packages `ca4-processor`, `ca4-restapi` and `ca4-producer` public once (GitHub: your profile, Packages, the package, Package settings, Change visibility), so the cluster can pull them without a password.

```
make deploy       # cloud site, stack, edge site and the proof, from a clean clone: one command (about 5 minutes: 4 min 58 s measured once, from a clean clone, on 2 December 2026)
make destroy      # everything away, and a scan of AWS that must find nothing
```

The same, step by step. Each step is safe to run again.

| Step | Command | What happens | Saves |
|---|---|---|---|
| 1 | `make cluster-up` | Terraform: VPC, subnet, route, firewall, three cluster machines, the gateway with an Elastic IP. Ansible: k3s on the three machines, WireGuard on the gateway. The laptop's key pair is made first (`make edge-keys`) | |
| 2 | `make up` | opens the SSH forward, applies the stack (`kubectl apply -k .`); the passwords and certificates are made inside the cluster by a Job | |
| 3 | `make edge-up` | writes the tunnel configuration and the producer settings, builds and starts the two containers (the tunnel container gets the two names as hosts entries), checks that the producer sees both names, waits for the handshake; the producer then sends a first run of 200 events | |
| 4 | `make tunnel-proof` | the six checks of section 2 | `evidence/tunnel-proof.txt` |
| 5 | `make smoke` | one tagged event from the edge, through the tunnel, Kafka, the processor and MongoDB, and back out of the REST API (also through the tunnel) | `evidence/smoke.txt` (saved with `tee`) |
| 6 | `make rest-demo` | the documented REST endpoint, called through the tunnel, with the count of the current run | `evidence/rest-demo.txt` |
| 7 | `make drill-tunnel` | the failure drill (section 5) | `evidence/drill-tunnel-<run>.txt` and `.json` |

At any time `make health` says whether the pipeline is OPERATING, DEGRADED or STOPPED. It asks six routes that do not use Prometheus, Loki or Grafana (Docker and the WireGuard handshake on the laptop, the probe, the producer's own numbers, the REST API through the tunnel, and Kubernetes through the SSH forward), so it still answers when the monitoring is down, and it names what is wrong and what still works. `make egress` shows what the tunnel carried in each direction: the cloud site's data out (the direction AWS bills) and in (free). Both are explained in [`runbook.md`](runbook.md), section 12.

To keep the whole output of a long command, add `2>&1 | tee evidence/NAME.txt` after it. The commands that save a file themselves replace the public addresses by placeholders first; output saved with `tee` is not cleaned, and `make` echoes the command with your home folder in it. So run `make scrub` before `evidence/` goes to Git: it removes your home folder, public addresses, account numbers and AWS ids from the text files, and `make verify` fails while one is not clean.

**One file holds the parameters.** [`infra/config.yml`](infra/config.yml): region, instance sizes, every range and port, the administrator's address (`admin_cidr: auto` means this computer's address at the time of `make cluster-up`). The run settings of the edge are options: `make edge-run RUN=name TOTAL=6000 RATE=20`. Every other command is in `make help`.

**Images, multi-arch.** `ca4-processor`, `ca4-restapi` and `ca4-producer` are built for `linux/amd64` (the AWS machines) and `linux/arm64` (an M-series Mac) from the same Dockerfiles. The cloud pulls them from `ghcr.io`; the laptop builds the producer image itself from the same Dockerfile ([`edge/docker-compose.yml`](edge/docker-compose.yml)).

## 5. The failure drill: the tunnel is cut

`make drill-tunnel` starts a new run of events, cuts the tunnel with `wg-quick down wg0` inside the `wg` container (the producer shares that container's network, so it keeps running), keeps it down for 3 minutes by default, brings it back, and asks the cloud site whether every event arrived exactly once. Every 5 seconds a line shows the tunnel, the producer's connection to Kafka, how many events were made and confirmed, and how many wait on the edge disk. Options: `make drill-tunnel DRILL_ARGS="--outage 600"` for a longer outage.

What a passing drill shows, as the checks at the end of its output:

- the tunnel was really cut, the producer noticed that Kafka was gone, and the probe pointed at the tunnel;
- the Prometheus alert `EdgeSiteUnreachable` fired while the tunnel was down, and cleared after it was back;
- every event made during the outage was on the edge disk when the tunnel came back, and Kafka confirmed nothing meanwhile;
- the producer reconnected and the disk emptied;
- **the cloud site holds every event, exactly once** (`complete: true`, `missing_count: 0`). A second copy is dropped only when a confirmation was lost on the way; the last check says how many were dropped. In the three drills of about 3 minutes it was 0; in the 10-minute cut it was 4, so the rule has run on a real site (`evidence/drill-tunnel-drill-1205-052313.txt`).

The drill ends with `RESULT: PASS` or `RESULT: FAIL` and the exit code says the same. If it stops half way, it brings the tunnel back up before it ends. The operator's side (what to look at, what to type, in what order) is [`runbook.md`](runbook.md); while the tunnel is cut, `make alerts` shows the alert that Prometheus in the cloud site raised (it asks Prometheus through the SSH forward, so it works without the tunnel). The video (at most 4 minutes, a link only, checked in a private window) shows the cut, the alert, the events piling up on the disk, the restore, and the count.

## 6. How the count stays exact

```mermaid
sequenceDiagram
  participant G as generator
  participant S as spool (edge disk)
  participant H as shipper
  participant K as Kafka (cloud)
  participant P as processor
  participant M as MongoDB
  G->>S: 1. write the event, event_id = run name + number
  H->>S: 2. read the oldest events
  H->>K: 3. send them through the tunnel
  K-->>H: 4. confirmed
  H->>S: 5. delete them, only now
  K->>P: 6. read a batch
  P->>M: 7. insert with _id = event_id (a second copy is dropped)
  P->>K: 8. save the place in Kafka, only after storing
```

- **At least once, then once.** If a confirmation is lost (the tunnel breaks after Kafka stored the batch), the shipper sends the batch again. The processor stores each event with `_id = event_id`; a second copy is refused by MongoDB with the duplicate-key code, the processor counts it (`processor_duplicates_total`) and carries on. Every other error still stops the batch without moving the place in Kafka.
- **The spool is bounded** (200,000 events, about 2 hours 47 minutes at 20 events per second). When it is full the producer waits instead of making events; it never drops one to make room.
- **After a failure** the shipper waits a pause that grows to at most 15 seconds (with some randomness) and opens a **new** connection, so one broken connection cannot hold it. After three failures in a row a **circuit breaker** opens: the first attempt after each pause is a trial of only 10 events, and when Kafka confirms it the batches grow again (10, 40, 160, then 500), so a cloud site that has just come back is not hit with a full batch at once. Nothing is dropped meanwhile. The producer's log says when the breaker opens and closes, and `producer_breaker_open` is its number.
- **The count:** `GET /runs/<run>?expected=N` is plain arithmetic over the stored sequence numbers: complete only when they are exactly `1..N`.

## 7. Deviations from CA2

CA4 extends the CA3 stack, which extended CA2. What CA3 changed from CA0 to CA2 (TLS and logins on Kafka, MongoDB and the REST API only, the Secrets made inside the cluster, 25 NetworkPolicies, Pod Security `restricted`, the monitoring, the HTTPS REST API) is in [CA3's README](../CA3/README.md), section *Deviations from CA0, CA1 and CA2*; all of it is still true in CA4. The table below lists what CA4 changed on top.

| Area | CA3 | CA4 | Why |
|---|---|---|---|
| Producer | a load Deployment and replay Jobs in the cluster | a Docker container on the laptop; in the cluster only the one-event smoke Job remains (`make smoke SMOKE_ARGS="--from cloud"`) | the edge site is the point of CA4 |
| Producer behaviour | send, and count failures | every event is written to an on-disk spool first and removed only after Kafka confirmed it; a growing pause, a new connection and a circuit breaker (small trial batches, then a slow start) after a failure; the spool is bounded and the source waits when it is full | an outage must not lose events |
| Event identity | none | `event_id` = run name + sequence number, used as the MongoDB `_id` | a second copy of an event is recognised and dropped |
| Processor | `insert_many` | `insert_many(ordered=False)`; "duplicate key" is counted and is not an error; every other error still stops the batch without committing | exactly-once effect on top of at-least-once sending |
| REST API | `/stats`, `/alerts`, `/events/<id>` | plus `/runs/<run_id>?expected=N` | an exact count after an outage |
| Kafka | one listener for the pods (plus two on the loopback) | plus an EXTERNAL listener (9095, TLS, client certificate) behind node port 30092, pinned to the server node, advertised as `kafka.ca4.internal:30092` | the way in for the edge, by name |
| Certificates | names inside the cluster | the Kafka and REST certificates also name `kafka.ca4.internal` and `api.ca4.internal` (`EDGE_ACCESS_NAMES` in the setup Job); no certificate holds an address | the laptop connects by name and checks the name |
| Addresses in the software | not an issue (one site) | none: the software uses names, and one hosts mapping in the edge's compose file turns them into the server's address | an address can change without a rebuild or a new certificate |
| AWS firewall | the Kubernetes API and the REST node port open to the administrator's address | the API closed (an SSH forward instead); the node ports open to the tunnel range only; the WireGuard port open to the administrator's address | nothing is reachable from the internet except SSH and WireGuard |
| Kubernetes API access | `kubectl` straight to port 6443 | `kubectl` through an SSH forward (`make admin-up`, started by the targets that need it) | the API is no longer open |
| NetworkPolicies | 25 | 26 (`kafka-external-ingress`); Prometheus may reach `10.99.1.0/30` port 8001 | the door for the edge, and monitoring the edge |
| Monitoring | the producers found by DNS | the edge producer is a static target through the tunnel; the alert rules `EdgeSiteUnreachable`, `EdgeBacklogGrowing`, `CloudNotStoring` and `EventsWaitingInKafka`; a dashboard row for the edge | the failure drill needs a signal |
| Cloud site | three machines | three machines plus the gateway machine (WireGuard, an Elastic IP, a route in the VPC) | the cloud end of the tunnel |
| Removed | the scaling test, the pod-deletion drill, the load generator and its autoscaler | not carried over (the processor's autoscaler stays) | CA4 has one failure drill: the tunnel |
| Names | namespace `ca3`, images `ca3-*` | namespace `ca4`, images `ca4-*` | no old name in the logs |

## 8. Tests, and what has not been run

**Run without a cloud** (`make test`, `make verify`, and by hand while the code was written):

- the unit tests: the spool (order, restart, the limit, the same event twice), the retries (pauses, a new connection, lost confirmations, the circuit breaker and its slow start), the duplicate rule against an in-memory MongoDB, the run count, the key code against the RFC 7748 test vectors, the certificates (names, signature), the edge configuration, the probe's verdicts, the verdicts of `make health` and the egress numbers, the clean-up of the evidence (what it replaces and what it leaves alone), the check that the Kafka door refuses a client without a certificate (against a made-up door that demands one and a door that does not), and the failure drill itself against a made-up edge and cloud (a clock that only moves when the drill sleeps);
- one test runs the whole edge path (spool, a Kafka that fails and loses confirmations, the processor's rule, the run count) and requires `complete: true`;
- `make verify` checks facts across files: section 1's ranges and ports, the firewall rules (nothing open to `0.0.0.0/0`), the policies, the images and their tags, the certificates' names, the dashboard, that nothing secret is in a file, that the README and the runbook name only commands and files that exist, and, when the Integrity Packet is in the folder, that every line it quotes is a line of the evidence file it names, that every file of `evidence/` is listed in it and that its links lead to files;
- the programs were also tested by breaking them on purpose (a changed rule must make a test fail), and the Docker Compose file, the Ansible syntax and the Makefile were parsed.

**Run on the real sites** (the first site on 1 December 2026, the second from a clean clone on 2 December 2026, the third on 4 December 2026; one Mac, one network): Terraform (`fmt`, `validate`, `plan`, `apply`: 28 resources, three times), Ansible on the four machines (its second run changes nothing), the Docker builds and containers, WireGuard (Docker Desktop's kernel has it: the log says `wg0 is up (kernel)`, saved in `evidence/wireguard-mode.txt`), Kafka's EXTERNAL listener with the two names in its certificate, Docker sharing the tunnel container's hosts file with the producer, the NetworkPolicy with an `ipBlock` in front of a node port (the tunnel's addresses get in), the SSH forward script, the GitHub workflows, Prometheus reading the edge through the tunnel, and the failure drill (on all three sites). The way a person does it by hand was run once on the second site: `make tunnel-down`, `make tunnel-status`, the same question to Prometheus that `make alerts` asks (the alert said `firing` while the tunnel was cut), `make tunnel-up`, and `make rest-demo`, which showed the run complete (1,800 of 1,800). Measured: `make deploy` took 4 minutes 58 seconds from a clean clone (the second site) and 4 minutes 10 seconds on the third site.

**Run on the third site** (built on 4 December 2026 and destroyed a few minutes after midnight that night; what had been tested only without a cloud before; the saved output is in `evidence/`):

- `make health` said OPERATING (`health.txt`) and DEGRADED in five different situations, each time with the cause and the command to use: the tunnel cut (`health-degraded.txt`), the gateway machine stopped (`gateway-down-health.txt`), Kafka stopped (`kafka-down-health.txt`), MongoDB stopped (`mongo-down-health.txt`, and again after the wording of two findings was corrected, `mongo-retest-health.txt`) and the monitoring stopped (`monitoring-down-health.txt`). `make egress` showed the two directions of the tunnel (`egress.txt`).
- The circuit breaker opened on the third failure in a row and closed when Kafka confirmed the first trial of 10 events, four times: in the 3-minute drill (14 failures, closed 0.37 seconds after the producer reconnected, `breaker-log.txt`), in the Kafka stop (23 failures, 0.42 seconds, `kafka-down-breaker-log.txt`), in the 10-minute cut (38 failures, 2.19 seconds, `drill-600-breaker-log.txt`) and in the gateway stop (14 failures, 0.36 seconds, `gateway-down-breaker-log.txt`).
- Kafka stopped on purpose while a run of 3,000 events went on (`make kafka-down`): the probe said `CLOUD SITE`, the alert `EdgeBacklogGrowing` fired (`kafka-down-alerts.txt`), 2,792 events waited on the edge disk and none was lost, and after `make kafka-up` the cloud site held 3,000 of 3,000 events (`kafka-down-rest-demo.txt`).
- MongoDB stopped on purpose during a run of 9,000 events (`make mongo-down`): Kafka kept the events (6,366 were waiting, `mongo-down-queries.txt`) and **no alert fired** (`mongo-down-alerts.txt`), because `CloudNotStoring` reads the processor's own numbers and a processor that is not ready has none. That was a gap in the design. It was closed with the alert `EventsWaitingInKafka`, which reads Kafka's own numbers (`prometheus-rules.txt`), and the test was run again with 3,000 events: the alert fired with 2,794 events waiting (`mongo-retest-alerts.txt`, `mongo-retest-lag.txt`), after `make mongo-up` no alert was pending or firing 74 seconds after that reading (`mongo-retest-alerts-after-up.txt`), and the cloud site held all 3,000 events (`mongo-retest-rest-demo.txt`). In the first test it held 9,000 of 9,000 (`mongo-down-rest-demo.txt`).
- The monitoring stack stopped on purpose during a run of 6,000 events (`make monitoring-down`): `make health` said DEGRADED with one finding, the pipeline went on (the number of stored flows kept growing) and `make smoke` passed (`monitoring-down-smoke.txt`), `make alerts` failed with a time-out error (`monitoring-down-alerts.txt`), and after `make monitoring-up` the cloud site held 6,000 of 6,000 events (`monitoring-down-rest-demo.txt`).
- A cut of the tunnel for 10 minutes (`make drill-tunnel DRILL_ARGS="--outage 600"`, 13,600 events at 20 per second; `drill-tunnel-drill-1205-052313.txt` and `.json`): the tunnel was down for 604 seconds, the producer noticed after 11 seconds that Kafka was gone, `EdgeSiteUnreachable` fired 23 seconds after the cut and cleared 5 seconds after the restore, and 12,063 events waited on the edge disk at the end (the oldest for 603 seconds). After the restore the handshake came back after 5 seconds, the Kafka connection after 21 seconds and the disk was empty after 59 seconds. The cloud site held 13,600 of 13,600 events, none missing, and it **dropped 4 second copies** (an event whose confirmation was lost was sent again and stored once): the first time that rule ran on a real site. Twelve numbers in the `.json` file are whole seconds and not the original fractions: the clean-up program had taken the 12 digits after the decimal point of those numbers for an account number and replaced them (a mistake of the program, since fixed and covered by a test); the `.txt` report was not affected.
- The gateway machine stopped on purpose during a run of 9,000 events (`aws ec2 stop-instances`, then `aws ec2 start-instances`, the commands are in the runbook, section 3; the two times are in `gateway-test-times.txt`). Two minutes after the stop, the probe said `GATEWAY OR INTERNET`, `make health` said DEGRADED, 2,600 events waited on the edge disk and the circuit breaker was open (`gateway-down-health.txt`, `gateway-down-tunnel-status.txt`, `gateway-down-breaker-log.txt`), and `make alerts` showed `EdgeSiteUnreachable` firing (`gateway-down-alerts.txt`). The machine had been stopped for 2 minutes 57 seconds when the start was accepted. Nothing else was done: 19 seconds later the producer was connected to Kafka again, `make health` said OPERATING two minutes after the start (`gateway-up-health.txt`, `gateway-up-tunnel-status.txt`), and the cloud site held 9,000 of 9,000 events, none missing (`gateway-down-rest-demo.txt`).
- The Kafka door with and without a client certificate (`kafka-no-client-cert.txt`, run at 05:53 UTC on 5 December 2026): through the tunnel, the client that showed the laptop's certificate was accepted, and the client that showed none was refused with the TLS alert `bad certificate`. The run was made with the program that is now `scripts/check-no-client-cert.py` (typed into the Terminal then; the file adds comments, an exit code and an optional wait setting).
- Encryption at rest: all four disks of the cloud site report as encrypted (`disks-encrypted.txt`), k3s reports that it encrypts the Kubernetes Secrets (`k3s-secrets-encryption.txt`), and FileVault is on for the laptop (`filevault.txt`).
- The autoscaler, which was not a planned test: `kubectl describe hpa processor` (`hpa-events.txt`) lists four rescalings of the processor from 1 pod to 2 ("cpu resource utilization above target") and four back to 1 ("all metrics below target") in 7 hours 33 minutes, and 11 percent CPU against the 70 percent target at that moment.
- `make destroy` took the third site away (28 resources destroyed; the clock of the scan says 06:09 UTC on 5 December, 00:09 central time), and the scan of AWS ended with `RESULT: CLEAN` (`destroy-scan.txt`), as it had after the first and the second site (`evidence/first-site/destroy-scan.txt`, `evidence/second-site/destroy-scan.txt`).

**Not run:** a source other than the tunnel being refused at the Kafka door by the NetworkPolicy (the door was tried with and without a client certificate, from the laptop only); the alert `CloudNotStoring` (it cannot fire while MongoDB is down, and nothing made a running processor stop storing); the verdict STOPPED of `make health`; a full spool (200,000 events); an outage longer than 10 minutes (the longest was 604 seconds); the `wireguard-go` fallback (Docker Desktop's kernel had WireGuard); the failures that [`runbook.md`](runbook.md) section 2 marks "designed, not run" or "expected, not tested" (the server machine or a worker machine stopping, the laptop asleep, the whole cloud site lost); a crash instead of a clean stop (`make kafka-down`, `make mongo-down` and `make monitoring-down` stop a part with `kubectl scale`, they do not kill it; the gateway was stopped as a machine, not crashed); the autoscaler under a load that was made for it in CA4 (the manifest is CA3's, whose test scaled it; in CA4 it was seen scaling by itself, see above, without a measurement); a wrong health signal; a bad change and going back to the old version; two failures at once; more than one edge site.

## 9. Troubleshooting

| Sign | Cause and fix |
|---|---|
| `make edge-up` ends with "no WireGuard handshake in 60 seconds" | `make tunnel-status` says where it breaks. Usually your internet address changed (new Wi-Fi, a hotspot): `make cluster-up` updates the firewall. If Docker Desktop's kernel has no WireGuard, the `wg` container falls back to `wireguard-go` and its log says so (`make edge-logs` shows the producer; the tunnel container's log: `docker logs ca4-edge-wg`) |
| `kubectl` times out | the SSH forward is closed or your address changed: `make admin-up`, then `make cluster-up` if it still fails |
| `kubectl` typed by hand cannot find the cluster | the kubeconfig of this cluster is `.secrets/kubeconfig.yaml` and the API is reached through the SSH forward: from the CA4 folder, after `make admin-up`, put `KUBECONFIG=$PWD/.secrets/kubeconfig.yaml` in front of the command |
| pods stay in `ImagePullBackOff` | the three packages on GitHub are not public yet (section 4), or the image workflow has not finished |
| you do not know what is wrong | `make health`: it says OPERATING, DEGRADED or STOPPED, names the cause and the command to use, and works when the monitoring is down ([`runbook.md`](runbook.md), section 12) |
| the producer's log says the batch was not confirmed | the tunnel is down or Kafka is unreachable: expected during a drill; otherwise `make tunnel-status` |
| a TLS error that names `kafka.ca4.internal` or `api.ca4.internal` | the certificate does not carry that name; [`runbook.md`](runbook.md), section 4 |
| `make edge-up` says the names do not lead to the server | the hosts entries did not reach the producer container: `docker exec ca4-edge-producer cat /etc/hosts` must list both names; `make edge-down`, then `make edge-up`; [`runbook.md`](runbook.md), section 4 |
| `make tunnel-proof` fails in part 6 | something answers from outside the tunnel that should not: a firewall rule was changed by hand |

## 10. Folder map

```
CA4/
  README.md, runbook.md, design.md   this file; what a person does when the connection breaks; the options, the choice and what it costs
  integritypacket.md, ai-guidance-log.md   the claims with their evidence, the assumptions, the failures and the risks; the AI's advice, what was tested and where it was wrong
  Makefile                every command (make help)
  VERSION                 the version of the three images
  infra/                  config.yml (every parameter), terraform/ (VPC, route, firewall, machines, gateway), ansible/ (k3s, the WireGuard gateway)
  edge/                   docker-compose.yml, wireguard/ (the tunnel container)
  producer/               the edge producer: producer.py, spool.py, shipper.py, probe.py, restcall.py, Dockerfile, the dataset, smoke/ (the one-event Job)
  processor/              the processor, store.py (the duplicate rule), bootstrap.py (the passwords and certificates)
  restapi/                the REST API, runs.py (the run count)
  kafka/ db/ observability/ policies/ rbac/ config/ bootstrap/    the cloud stack (kubectl apply -k .)
  scripts/                edge.py, healthlib.py (the verdicts of make health), admin-tunnel.sh, smoke-test.py, drill-tunnel.py and drilllib.py, verify_ca4.py, wgkeys.py, cleanup-scan.py, ca4lib.py, scrub-evidence.py and scrublib.py (the clean-up of evidence/), check-no-client-cert.py (the Kafka door without a certificate), packetlib.py (the checks of the Integrity Packet)
  tests/                  the unit tests
  evidence/               what the commands save (created by them)
```

Which folder belongs to which site:

| Site | Its manifests and settings | Its programs | How it is applied |
|---|---|---|---|
| **Cloud site** (AWS, k3s) | `infra/terraform/` and `infra/ansible/` (network, machines, gateway, Kubernetes); `kafka/`, `db/`, `observability/`, `policies/`, `rbac/`, `config/`, `bootstrap/`, `namespace.yaml` and `kustomization.yaml` (the stack) | `processor/`, `restapi/` | `make cluster-up`, then `make up` (`kubectl apply -k .`) |
| **Edge site** (the laptop, Docker) | `edge/docker-compose.yml` and `edge/wireguard/` (the tunnel container) | `producer/` | `make edge-up` |
| **Both** | `infra/config.yml`: every range, port and name, written once and read by Terraform, Ansible and the edge scripts | | |
