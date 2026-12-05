# CA4 design: the options, the choice, and what the choice costs

This page is the reasoning behind the two sites. [`README.md`](README.md) says what was built and how to run it; [`runbook.md`](runbook.md) says what a person does when it breaks. This page says what else could have been built, why this was chosen, and what it gives up. It is the source for the risk section of the Integrity Packet.

**How to read the labels.** *Built* means it is in this folder. *Measured* means a number I got by running a program in a sandbox (not on the laptop and not on AWS). *From class* means the professor said it in class (12 or 19 November, or 3 December) and I wrote it down; I did not install or test it. *Not tested* means exactly that.

## 1. The decision in one paragraph

The edge site (a laptop with Docker) and the cloud site (k3s on AWS) are joined by **one WireGuard tunnel that ends on a small gateway machine inside the VPC**. The producer on the laptop talks to Kafka and the REST API **by name** (`kafka.ca4.internal`, `api.ca4.internal`), through that tunnel. Kafka is in the cloud only; no broker is ever on the laptop. Every event is written to a disk spool on the laptop first and removed only when Kafka has confirmed it, so a cut tunnel delays events and does not lose them. This is the right size for **one** edge site. It is not the right design for ten, and section 3 says where the line is.

## 2. Three ways to connect the sites

| | **A. WireGuard tunnel to a gateway** (built) | **B. An overlay network** (Headscale or ZeroTier; Calico inside Kubernetes) (not built) | **C. The edge writes to S3, the cloud loads it** (not built) |
|---|---|---|---|
| How it works | one tunnel, one gateway machine, one route in the VPC; the laptop reaches the cloud subnet as if it were local | every machine runs a small client and joins a virtual network that a controller manages; they all see each other on one address space, wherever they are | the producer puts each event in a bucket under a name made from its event id; a job in the cloud reads the bucket and feeds Kafka or MongoDB |
| Good | small and easy to explain; key-based; only one UDP port is open; the cloud stack from CA3 stays as it was (Kafka with mutual TLS, the same policies); I can cut it on purpose and watch | adding a site is one more client, not a new gateway and a new address range; encryption is built into the network; no machine is a funnel for all traffic; the software never sees the hardware layout (this is what the professor asked us to look at) | no inbound port at all on the cloud side; the bucket is the persistent spool (the same name twice is the same object, so a repeat cannot create a second copy); ingress is free |
| Bad | the gateway is one machine, so one funnel and one single point of failure; every new edge needs an address and a key added on the gateway; the producer cannot do anything without the tunnel (the coupling moved, it did not go away) | one more service to run and to keep alive (the controller); more parts for one laptop; the laptop's client and the cluster's clients must all agree; it makes it easy to spread Kafka across the cloud boundary, which is the expensive thing (section 5) | the pipeline is no longer live: a loader polls the bucket, so there is a delay; the laptop needs AWS credentials that must be locked down; one object per event means one request per event (72,000 an hour at 20 events a second, and S3 charges per request: I did not look up the price); Kafka is no longer what the edge talks to, so the clients, the TLS, and the exactness design all change |
| Status | built and run on the real sites (README section 8) | from class and from reading; **not installed, not tested** | from class; **not installed, not tested** |

On Calico: as far as I understand it, it is the network layer of a Kubernetes cluster. A laptop that only runs Docker Compose is not part of that cluster, so Calico alone would not reach the edge. I did not test that either.

**A fourth way, rejected: open Kafka's port to the internet.** This was the professor's first option on Nov 19. It is the easiest to set up, and he named what it costs: security problems, a result that is more fragile (unless the address is locked, which AWS can do), more configuration and management and so harder to automate, and a hard-coded endpoint in the producer. I did not build it. In this design no inbound firewall rule is open to `0.0.0.0/0` (`make verify` checks it): from the internet only SSH and the tunnel's UDP port get in, and only from the administrator's address. The gateway's public address is fixed (an Elastic IP, the "lock in an IP address" he mentioned), but no file in this folder holds it: `make edge-config` reads it from Terraform and writes it into the laptop's tunnel configuration, which Git ignores. One more variant, where the edge publishes to a managed cloud service that feeds Kafka, has the same shape as C (a cloud service in the middle, no inbound port): **not built, not priced**.

## 3. Why A, and where it stops being the right choice

The professor's point on Nov 19, in my words: with one machine at the edge, a plain secure tunnel is enough, and an overlay network is not worth its extra parts; with two or three more machines, the work of connecting them is what an overlay network does for you. I chose A because CA4 has one edge site, because it keeps the CA3 security work unchanged, and because the failure I have to show (cut the tunnel) is easy to cause and to explain.

What I accept by choosing A, and what the Integrity Packet must say:

- **Scalability.** The tunnel range is a `/30`: two usable addresses, one for the gateway and one for the laptop. A second edge does not fit. This is the limit the professor named in class (more producers need more addresses on the gateway).
- **One funnel.** All edge traffic crosses one `t3.micro` gateway in one availability zone. If it stops, the tunnel stops. The edge keeps working (it keeps its events), but nothing reaches the cloud until the gateway is back. I stopped it on purpose on 4 December 2026: the edge kept its events (2,600 waited on the disk after 2 minutes), and the tunnel was back 19 seconds after AWS accepted the start command (runbook, section 2). How fast the gateway can forward was **not measured**. The producer's own load is small: about 46 KB per second (0.37 megabit), section 5.
- **One data path.** The SSH forward is a second way in for the *person* (`kubectl`); it is not a second route for the *events*. A second gateway in another zone, or a second tunnel over another network, would remove the single point. I left it out because the drill is about one path being cut and the producer holding the events.
- **Coupling.** The producer is loosely coupled to Kafka (it only knows a name and a port) and tightly coupled to the tunnel (without it, it cannot ship). That is the trade the professor and Michael Jan described: the coupling moved, it did not go.

**When to switch to B:** at about three edge sites, or when an edge sits behind another network that cannot reach the gateway's UDP port, or when one site must reach another site directly. What would change if I did it: the gateway and the VPC route go away; the hosts entries in the compose file (the one place a name becomes an address, section 4) become the overlay's own name service or a private DNS zone; the producer image, Kafka's advertised name, the certificates and the manifests stay as they are. That claim follows from how the names are built; **it was not tried**.

## 4. What a second edge would need (not built)

`infra/config.yml` describes one laptop. For a second edge:

1. A wider tunnel range (a `/29` holds six addresses) and one `[Peer]` block per edge on the gateway, each with its own key. `make verify` would have to learn the list.
2. Its own `run name`. An event id is `run name` + number, and MongoDB keeps one document per id, so **two edges that use the same run name would silently overwrite each other's events**. The run name must contain the site.
3. One Prometheus target per edge (today there is one static target, the laptop's tunnel address).
4. The same producer image and the same cloud stack: they do not change.

## 5. What crosses the boundary, and what it costs

Numbers from the sandbox (**measured**, not on the laptop and not on AWS):

| What | Value |
|---|---|
| One event as JSON, over the 5,000 rows of the dataset | mean 2,294 bytes (smallest 2,180, largest 2,482) |
| Edge to cloud at 20 events per second | about 46 KB per second (0.37 megabit per second); **about 165 MB an hour; about 4 GB a day** |
| The spool on the laptop's disk, with its write-ahead log | about 4.35 KB per event (20,000 events took 87 MB) |
| The spool at its limit of 200,000 events | about 870 MB (830 MiB), **projected** from the 20,000 measurement; it needs that much free room in Docker Desktop's disk |
| 200,000 events at 20 per second | 2 hours 47 minutes: how long an outage the spool can hold before the producer waits |

**Direction matters for the bill.** From AWS's own pages: data into AWS is free (the architecture blog, "no charge for inbound data transfer across all services in all Regions"), and the first 100 GB a month going out to the internet is free (the EC2 pricing page). AWS's VPC pricing page uses **$0.09 per GB** for data out to the internet in its worked example (the first tier, above the free 100 GB), and that is the figure `make egress` uses; check the page before putting a cost in the report.

What goes **into** the cloud: the events (165 MB an hour). Free.

What goes **out** of the cloud to the laptop, through the gateway's public address, and so counts as going out: Kafka's confirmations and handshakes, and the answers of the REST API. (Prometheus reading the producer sends a small request out and receives the large answer in, which is free.) All of it is small. `make egress` measures it from WireGuard's counters on the laptop and prints both directions. I ran it on the third site on 4 December 2026: since the tunnel was last brought up, 1.8 MiB had gone out of AWS (the billed direction) and 4.9 MiB had gone in (`evidence/egress.txt`). 100 GB is far above anything the drill sends.

**The expensive mistake is the one the professor warned about:** putting a Kafka broker on each side of the boundary, so the brokers copy data to each other for as long as they run. This design has **one** Kafka, in the cloud. Nothing replicates across the tunnel. If a second site ever needs its own broker, that is the moment to look at the cost again.

### The levers I have, and which ones I used

On Dec 3 the question was what a design like this lets you pull to control the bill. Going through it:

**Used**

- **The direction of the data.** The events go *into* AWS, which is free; only small answers go out (above). The two places the professor named where data leaves the cloud, the REST answers and Prometheus reading the producer, are the two small flows here.
- **One broker, in the cloud, next to its consumers.** The processor, MongoDB and the REST API run beside Kafka. A consumer on the laptop would make every message it reads leave AWS, so every single message would be paid for; none runs there.
- **A buffer at the edge instead of a bigger cloud.** The spool holds up to 200,000 events on the laptop's disk (2 hours 47 minutes at 20 events a second), so nothing in the cloud has to be sized for an outage.
- **No managed extras.** The Terraform builds no NAT gateway and no load balancer (28 resources in all). I did not price what they would cost, so no saving is claimed.
- **The site exists only while it is used.** `make deploy` builds all of it from a clean clone in 4 minutes 58 seconds (measured on 2 December) and `make destroy` removes it in about 12 minutes. The first site ran about 8 hours and the second about 2 hours 14 minutes. The professor's example of scaling by the clock (a service that is used 16 hours a day, five days a week) is a smaller form of the same idea; taking the whole site down when nobody uses it is the larger form.
- **A check after the destruction.** `make destroy` ends with `make scan`, which asks AWS for everything that carries this project's tag and for everything that costs money (machines, disks, Elastic IPs, NAT gateways, load balancers). It can also be run alone, at any time. This is the professor's advice on Dec 3: check after you destroy, and automate it, because unused machines nobody remembers are where the bill goes.

**Not used**

- **A billing alarm.** In class a student said he has alerts on anything that is billable, and the professor said that is what you want. I have none; AWS offers budget alerts and I did not set one up.
- **Smaller or fewer machines.** The cluster is three `t3.medium` machines. How much of them the pipeline uses was not measured, so I cannot say that a smaller size would work.
- **Interruptible machines.** They could suit pods that hold no data (the processor and the REST API). Kafka's and MongoDB's disks are tied to one machine each (section 6), so those two could not use them. Not tried.
- **Option C** removes the broker from the edge's path, but it costs one request per event (section 2). Not priced.

## 6. Layers: what provisions, what deploys, and where a name becomes an address

| Layer | What it does | Written in |
|---|---|---|
| Provision the infrastructure | the VPC, the subnet, the route, the firewall, the machines, the Elastic IP | Terraform (`infra/terraform/`) |
| Configure the machines | k3s on three of them, WireGuard on the gateway | Ansible (`infra/ansible/`) |
| Deploy the software, cloud | Kafka, the processor, MongoDB, the REST API, the monitoring | `kubectl apply -k .` (the manifests) |
| Deploy the software, edge | the tunnel container and the producer | Docker Compose (`edge/docker-compose.yml`) |
| The plan that all four read | every range, port and name | `infra/config.yml` |

The software layer holds **names**. Kafka tells its clients to use `kafka.ca4.internal:30092`; the certificates carry the DNS names `kafka.ca4.internal` and `api.ca4.internal`, not addresses; the producer, the probe and the REST calls use the names; inside the cluster everything uses Kubernetes service names, as in CA3. A name becomes an address in exactly **one** place: the `extra_hosts` lines that Compose gives the tunnel container, made from `infra/config.yml`. `make verify` scans the software layer and fails if the address of the gateway or of a cluster machine appears anywhere except the plan and the documents.

**Where a fixed value is still written, and why (the honest list):**

- **Ranges** (the VPC, the tunnel, the node-port rules in the firewall, two NetworkPolicies, the Prometheus target). A firewall rule and a NetworkPolicy need a range, and a Kubernetes manifest cannot read `config.yml`. They repeat the plan, and `make verify` checks that they say the same thing.
- **The two tunnel addresses** (`10.99.1.1`, `10.99.1.2`). They are the ends of the tunnel. The probe and the Prometheus target take them from the plan.
- **Kafka is pinned to the k3s server machine** (label `ca4/role: server`). The node port reaches the broker only on that machine, and that is what keeps the source address that the NetworkPolicy checks. The professor wants placement to be decided as late as possible; this is a placement I fixed, on purpose, and the price is in the runbook (the server machine stopped means the door is closed until it returns).
- **MongoDB's disk is tied to the machine** it started on (a local-path volume). If that machine is lost, so is the disk.
- **The hosts entries are made when `make edge-up` runs.** If the server's address changed, `make edge-up` makes them again; a running container does not notice.

## 7. Encryption: in transit, at rest, in use, and who holds the keys

| | What is done | What is not done |
|---|---|---|
| **In transit** | WireGuard around everything between the two sites; inside it, Kafka with mutual TLS and the REST API over HTTPS with a login; inside the cluster, the TLS of CA3. Checked through the tunnel: Kafka accepted a client with the laptop's certificate and refused a client with none (`evidence/kafka-no-client-cert.txt`) | the monitoring inside the cluster: Prometheus scrapes its targets, Grafana reads Prometheus and Loki, and Alloy writes to Loki, all over plain HTTP (for example `http://loki:3100`). The NetworkPolicies in `policies/observability.yaml` limit which pods may reach them, but nothing encrypts that traffic. CA3 had the same gap, and it is still open |
| **At rest, cloud** | every disk of every machine is encrypted (`encrypted = true` in Terraform); k3s encrypts the Kubernetes Secrets (`secrets-encryption: true`). Checked on the third site on 4 December 2026: AWS reported all four volumes as encrypted (`evidence/disks-encrypted.txt`) and k3s reported its secrets encryption as Enabled (`evidence/k3s-secrets-encryption.txt`) | no key of mine is set in the code, so the disks use the account's default disk key, which **AWS manages and holds**. The professor's advice is to encrypt the data yourself before it goes in and to keep the keys. That is not done at the application level: the events are stored as plain documents in MongoDB, on an encrypted disk |
| **At rest, edge** | nothing of mine | the spool is a plain SQLite file in a Docker volume. It is only as protected as the laptop's own disk encryption: FileVault was On when I checked on 4 December 2026 (`evidence/filevault.txt`), and that is the whole protection |
| **Keys, edge** | the laptop's WireGuard private key and the Kafka client certificate and key are plain files in `.secrets/edge`, in a folder that only this user can open, and they are mounted read-only into the containers | a key broker (the professor's advice on Nov 12: agents should not hold keys, a broker should) was not built. The producer holds its own Kafka key |
| **In use** | nothing | memory encryption (Intel and AMD offer it) was named in class; not used |

## 8. What happens when each part fails

[`runbook.md`](runbook.md) section 2 is the table: for each failure it says what keeps running, what is degraded, what stops and how, and how it comes back. In one sentence each: when the **tunnel** is cut the edge keeps its events and the cloud keeps running; when the **gateway** stops it is the same, and the Elastic IP lets the laptop find it again by itself (seen on 4 December 2026: 19 seconds after AWS accepted the start command); when **Kafka, the processor, MongoDB or the REST API** stop, Kubernetes starts them again and the events wait on the edge disk or in Kafka; when the **server machine** stops the Kafka door is closed until it is back; when an **agent machine** stops, MongoDB stays down until that machine returns, because its disk is on it. When **monitoring** stops, the pipeline goes on and only the alerts, the dashboards and the log search go (section 11). When the **whole cloud site** is lost, the edge keeps its events for about 2 hours 47 minutes at 20 events a second, and what the site had already stored is lost, because there is no copy of Kafka or MongoDB outside the cluster (section 12).

On Nov 12 the professor asked, for each failure, whether the system still **operates**, **runs degraded** or **shuts down gracefully**, and said the risk section of the Integrity Packet must say so. The columns "keeps running", "degraded" and "stops" of the runbook table are those three answers.

Single points of failure that are still in the design: the gateway, the k3s server (one control plane), the one Kafka broker, the one MongoDB. The tunnel drill was run on all three sites and passed each time: the edge kept every event through cuts of about 3 minutes, and through one of 10 minutes (604 seconds, 13,600 events, none lost, 4 second copies dropped). On 4 December 2026 Kafka, MongoDB, the monitoring stack and the gateway machine were also stopped on purpose while the edge site ran, and no event was lost (README section 8; the runbook, section 2, says what was seen). The others (the server machine or a worker machine stopping, the laptop asleep, the whole site lost) were designed and **not run**.

## 9. Gaps I know about

- **No alert reaches a person.** Prometheus evaluates `EdgeSiteUnreachable`, `EdgeBacklogGrowing`, `CloudNotStoring` and `EventsWaitingInKafka`, but there is no Alertmanager, so nothing sends a message. In the drill the alert is read from Prometheus's own API. A human in the loop means a person looking at Grafana or running `make alerts` or `make tunnel-status`.
- **The monitoring runs in the cloud.** If the whole cloud site is gone, no alert fires. The probe on the laptop is the view from outside.
- **It ran on a real cloud, on three sites built one after the other, on one network and one Mac.** README section 8 lists exactly what was and was not run.
- **The hosts-file trick is the piece that depends on Docker.** The producer finds the names because it shares the tunnel container's network, and Docker shares that container's hosts file with it. It worked on all three deployments on Docker Desktop for Mac; I did not try Linux or Windows. `make edge-up` checks it straight away and stops with a clear message if the names do not resolve.
- **No alert says "monitoring itself is down".** If Prometheus, Loki or Grafana stops, nothing tells a person by itself. `make health` says it when a person runs it (it asks Kubernetes from the laptop, so it does not need Prometheus), `make status` shows the pods, and `make alerts` fails (section 11).
- **No copy of Kafka or MongoDB outside the cluster.** Each has one copy on one disk. If the cloud site is lost, what it had stored is lost (section 12).
- **No billing alarm, and the size of the machines was never measured** (section 5).
- **The autoscaler was not tested on purpose in CA4.** The manifest is CA3's, and CA3's test exercised it. In CA4 it scaled the processor between 1 and 2 pods on its own, eight times in all, while the tests ran (section 10); I did not measure the load or how long each change took.
- **No small test before a big change.** One `make up` applies to everything; there is no canary and no blue-green step (section 12).
- **The producer holds its Kafka key as a plain file** on the laptop (section 7).
- **Prometheus and Loki traffic is not encrypted inside the cluster.** Prometheus, Grafana and Alloy talk to each other over plain HTTP (section 7). The NetworkPolicies limit who can reach them, but nothing encrypts the traffic. CA3 had the same gap, and CA4 did not close it.

## 10. Scaling: what grows, what does not, and what it reads

| Part | How many | Who changes it |
|---|---|---|
| Processor | 1 to 3 pods | the autoscaler ([`processor/hpa.yaml`](processor/hpa.yaml)): above 70 percent CPU it adds a pod. The most is 3 because the topic has 3 partitions, and one consumer per partition is the most that works in parallel |
| REST API | 2, fixed | nobody. Two pods, so that one keeps answering while the other restarts |
| Kafka, MongoDB | 1 each, fixed | nobody. They are the single points of failure of section 8 |
| Cluster machines | 3 (one server, two workers) | a person: `agent_count` in `infra/config.yml`, then `make cluster-up`. I only ever ran it with 2 workers |
| Edge site | 1 | a person; section 4 says what a second one needs |

**How the autoscaler behaves** (from the manifest; and on the third site it was seen scaling by itself, see the last bullet below). It looks every 15 seconds. To scale up it adds one pod every 30 seconds, with no waiting. To scale down it waits for 60 seconds of low CPU and then removes one pod every 30 seconds, so 3 pods become 1 in about 2 minutes. Kubernetes's own default is to wait 5 minutes before scaling down, and the comment in the manifest says that a longer wait is the safer choice when the load comes in short waves. I chose 60 seconds so that a test can show the whole way down.

**What it reads.** CPU, from metrics-server (k3s ships it), and not from Prometheus. So the scaling does not depend on the monitoring, and adding the autoscaler coupled nothing new to it. If a metric cannot be read, Kubernetes does not scale down on it: it skips a scale-down that the other metrics suggest. With one metric I expect the autoscaler to keep the pods it has. I did not try it.

**What I did not do.**

- **Scale on more than one signal.** In class on Dec 3 the professor said that scaling on one number is fragile, and that utilization or throughput can sit beside the queue depth. Here the one number is CPU. CPU is a late signal: when the processor is busy, events are already waiting. The number that says it earlier is how far the processor is behind in Kafka, and `kafka-exporter` already publishes it. Using it needs an adapter (or KEDA) and would make the scaling depend on Prometheus, which is the coupling section 11 avoids. It is a trade, and I chose the one with fewer parts.
- **Scale by the clock.** Section 5 covers the form that I used: the whole site exists only while it is used. The load here is the producer's rate, which I set myself, so there is no daily pattern to follow.
- **Show a scale-up in CA4.** The manifest is the same as CA3's apart from the namespace, and CA3's scaling test took the processor from 1 pod to 3 and back to 1 under load (its saved output is in the CA3 folder). I did not repeat that test in CA4. But the third site shows the autoscaler at work without a test: `kubectl describe hpa processor` on the evening of 4 December 2026 lists four rescalings of the processor from 1 pod to 2 ("cpu resource utilization above target") and four back to 1 ("all metrics below target") in 7 hours 33 minutes, and 11 percent CPU against the 70 percent target with 1 pod at that moment (`evidence/hpa-events.txt`). I do not know the load behind each change (most likely the processor catching up after a stop of a test), and 3 pods do not appear in that list.

## 11. When monitoring is down

The question on Dec 3 was what to do when the thing that measures the system stops. Three positions came up in class: take the system down until it can be measured (the risk is lost work, for a time nobody knows); keep it running, because its parts do not depend on each other (the risk is running blind); or add a second monitor that watches the first (it costs money and adds parts, and the chances that something is broken multiply). The professor's other point was to check for new coupling every time a monitor or a scaler is added.

**What this design does.** No program of the pipeline calls Prometheus, Loki or Grafana. The producer, the processor and the REST API do not wait for them, and the autoscaler reads metrics-server, not Prometheus (section 10). So if monitoring stops, the pipeline keeps taking, storing and answering. I knew that from reading the code and the manifests, and on 4 December 2026 I watched it on a real site. `make monitoring-down` stopped the three; with them gone `make health` said DEGRADED with one finding (`evidence/monitoring-down-health.txt`), the pods of the pipeline stayed ready, the number of stored flows kept growing, `make smoke` passed (`evidence/monitoring-down-smoke.txt`), and `make alerts` failed with a time-out instead of saying that nothing was wrong (`evidence/monitoring-down-alerts.txt`). `make monitoring-up` brought them back in 32.5 seconds, with an empty history, and the 6,000 events of the run were all stored (`evidence/monitoring-down-rest-demo.txt`).

**What is lost while it is down.** The alerts, the dashboards and the log search. `make alerts` asks Prometheus, so while Prometheus is down it fails with an error; by how its recipe is written it does not print "No alert is pending or firing", so a question that failed is not read as a quiet system (not tried). Prometheus and Loki keep 24 hours of history in the pod's own temporary storage, so the history is lost when the pod is deleted and made again.

**What still works without it.** `make tunnel-status` (the probe runs on the laptop), `make smoke`, `make rest-demo`, and the count of a run, `GET /runs/<run>?expected=N`. None of them asks Prometheus. They are the second signals of section 12.

**What is missing.** No alert says "Prometheus itself is down" (and there is no Alertmanager, section 9). The first sign would be a person looking at `make status` or at Grafana.

**My position:** keep running, accept being blind for a while, and use the second signals above. I did not add a second Prometheus: it would be one more part that can fail, it would have to be checked for new coupling, and what it would hold is 24 hours of numbers in temporary storage. This is a decision with reasons, **not a test**.

## 12. Control, telemetry and data; coupling; what one bad signal can do

On Nov 12 the professor's lesson from a large cloud outage was that the control plane (for him: the autoscaling and the telemetry) and the data plane must not be mixed, that one health signal is fragile (a check that wrongly says "unhealthy" can switch off healthy machines, and the system takes itself down), and that coupling, explicit or implicit, is the first thing to look for when something cascades. This section goes through that for CA4. I keep a third group apart as well, what a person does to the system (README section 1 calls it the "control path").

| Group | What is in it here | Carried by |
|---|---|---|
| **Data** | the events, from the producer to Kafka, the processor and MongoDB; the REST answers | the WireGuard tunnel between the sites, the pod network inside the cloud site |
| **Telemetry and scaling** (the professor's control plane) | Prometheus, Loki, Grafana, Alloy, the two exporters; the autoscaler and metrics-server | the pod network; the producer's numbers cross the tunnel |
| **Management** (what a person does) | Terraform, Ansible, SSH, `kubectl`, `make` | SSH to the gateway, and an SSH forward to the Kubernetes API (port 6443 is not open to the internet); not the tunnel |

```mermaid
flowchart LR
  subgraph EDGE["Edge site: the laptop"]
    PR["producer<br/>and spool"]
    PB["probe"]
  end
  subgraph CLOUD["Cloud site: AWS"]
    GW["gateway<br/>(the one funnel)"]
    KF["Kafka<br/>(on the k3s server)"]
    PC["processor<br/>(1 to 3 pods)"]
    MG["MongoDB"]
    RA["REST API"]
    MON["Prometheus,<br/>Loki, Grafana"]
    AS["autoscaler<br/>(metrics-server)"]
    API["Kubernetes API<br/>(on the k3s server)"]
  end
  ADM["administrator's<br/>address"]
  PR ==>|"DATA"| GW ==> KF ==> PC ==> MG
  RA --> MG
  PB -.->|"second signal,<br/>outside the tunnel"| GW
  MON -.->|"TELEMETRY through<br/>the tunnel (implicit)"| GW
  MON -.->|"TELEMETRY"| PC
  AS -.->|"SCALING"| PC
  ADM -.->|"MANAGEMENT:<br/>SSH forward"| API
  ADM -.->|"same address opens<br/>the tunnel port (implicit)"| GW
```

Thick arrows carry the data; dotted arrows are telemetry, scaling, management and the second signal. "Implicit" marks a coupling that nobody wrote down on purpose: it comes from how the parts happen to be connected.

**Where they are apart.** The management path does not use the tunnel, so I can still look at the cloud site when the tunnel is cut (this is how `make alerts` works during the drill). Which pod may reach which is decided by 26 NetworkPolicies behind a default deny; Prometheus may read the pipeline pods' metric ports and, outside the cluster, only the producer's port through the tunnel. No pipeline program calls the monitoring (section 11).

**Where they are not apart.** The professor suggested separate networks for observability and for data. Here they are separated by rules, not by wires: one pod network carries both. The producer's numbers cross the data tunnel, so when Prometheus cannot read them, the alert `EdgeSiteUnreachable` cannot tell a cut tunnel from a stopped producer or a sleeping laptop; that is why the probe on the laptop exists. And the firewall follows one address, the administrator's: when it changes, SSH and the tunnel stop together. That coupling was implicit, and I found it on 1 December on the first site; `make cluster-up` writes the new address, and the runbook has a row for it.

| Coupling | Explicit or implicit | What it means |
|---|---|---|
| Producer and Kafka | explicit | by name (`kafka.ca4.internal`) through the tunnel; the spool decouples them in time |
| Producer and tunnel | explicit | without the tunnel it cannot ship; it keeps its events |
| A name and an address | explicit, in one place | the hosts entries that `make edge-up` makes (section 6) |
| Firewall and the administrator's address | implicit | SSH and the tunnel's port are opened to the same address; a new address breaks both until `make cluster-up` |
| Edge numbers and the data tunnel | implicit | Prometheus reads the producer through the tunnel, so one break looks like three |
| Kafka and the k3s server machine | explicit | Kafka is pinned there (a label); the server stopped means the Kafka door is closed |
| MongoDB and the machine its disk is on | implicit | the disk is local to the machine where `mongo-0` started |
| Processor and MongoDB | explicit | when MongoDB cannot be reached the processor stops without moving its place in Kafka, and Kubernetes starts it again |
| Autoscaler and monitoring | none | the autoscaler reads metrics-server |
| Pipeline and monitoring | none | no program of the pipeline calls it |

**More than one signal.** A cut tunnel can be seen four independent ways: the alert in Prometheus, the probe on the laptop (it says which of the tunnel, the cloud site and the internet is gone), the run count from the REST API, and `make smoke` (a small synthetic transaction that goes the whole way, through the tunnel, Kafka, the processor, MongoDB and the REST API). Two of the probe's four verdicts have never been produced on a real site (runbook, section 9). Nothing watches Prometheus itself (section 11).

**The health checks, and what a wrong answer can do.**

- The REST API has two: `/health` (the web server answers; it does not look at MongoDB) and `/ready` (MongoDB answers). If MongoDB is down, the pods leave the Service but are **not** restarted: a false "unhealthy" does not make things worse.
- The processor's liveness check starts failing when its loop has not turned for 60 seconds, and Kubernetes restarts the container when it keeps failing (the check runs every 20 seconds).
- Nothing in the design switches a machine off on a health signal, and the autoscaler only moves the processor between 1 and 3 pods. The worst that a wrong signal can do here is restart a pod or take it out of a Service. Every change to a machine is a command that a person runs (`make cluster-up`, `make destroy`); nothing shuts machines down by itself, so there is no automatic shutdown for a human to approve. A threshold with an approval step (the professor's example: more than a set percentage of the servers) is not built. I did **not** test a false signal.

**Back pressure and retries.** In class on Nov 12 I raised the retry storm (clients that retry without a limit and overload the servers that still work); the professor's answer was back pressure (tell the clients to stop asking) and a short circuit (cut them off at the first sign of a cascade). Here, when Kafka does not confirm, the producer's shipper waits 1 second, then 2, 4 and 8, and at most 15 seconds, each time a random 50 to 100 percent of that, so that many producers would not retry at the same moment. When the spool is full, the source stops making events and nothing is dropped. Since 4 December there is also a **circuit breaker** in the shipper (`producer/shipper.py`): after three failures in a row it is *open*, and the first attempt after each pause is a *trial* of only 10 events (*half-open*); when Kafka confirms it the breaker *closes* and the batches grow again, 10, 40, 160, then 500 (the *slow start*), so a cloud site that has just come back is not hit with a full batch. It is the short circuit the professor named, in the place where a retry storm would start. Unit tests cover it (`tests/test_shipper.py`); it has **not** been run on a real site yet (the producer's log shows `circuit breaker OPEN` and `circuit breaker CLOSED` during `make drill-tunnel`). There is **no** rate limit on the REST API; the only way in to Kafka and to the REST API is the tunnel.

**Blast radius.** Two sites; a default deny between pods; the edge keeps working when the cloud does not. There is no canary and no blue-green step: one `make up` applies to everything. Going back to an older version means writing the old version into `VERSION` and into the image lines of the manifests (`make verify` requires them to agree) and running `make up`; the old images stay in the registry. I did not try it.

**If the cloud site is gone.** The edge keeps making events and keeps them on its disk for about 2 hours 47 minutes at 20 events a second, and then the producer waits. What the site had stored is lost: there is no backup of Kafka or MongoDB. `make deploy` makes a new, empty site in about 5 minutes (4 minutes 58 seconds measured). The events come from a dataset file on the laptop and each has the name `run name` + number, so a run can be made again under the same name and MongoDB keeps one document per name; a real stream of sensor readings could not be made again. I did not try that.

**The FAA lesson.** The professor's example of business continuity was a backup link that nobody had checked and that had been down for months. I checked four of mine on 4 December 2026 (`make kafka-down`, `make mongo-down` and `make monitoring-down`, and the gateway machine stopped as a machine, all on a real site with the edge site running), and one of them was broken: when MongoDB stopped, no alert fired, because `CloudNotStoring` reads numbers that disappear together with the processor. I added the alert `EventsWaitingInKafka`, which reads Kafka's own numbers, and ran the test again: it fired. The gateway, the single point that I had listed and nobody had stopped, came back by itself 19 seconds after AWS accepted the start command. The rows of the runbook that are still marked "designed, not run" are the links I have not checked.

## 13. What the class asked for, point by point

Every point the professor made on 12 November, 19 November and 3 December that bears on CA4, what this design does about it, and where. "Built" means it is in this folder; "not tested" means exactly that.

| What the professor raised | What this design does | Status | Where |
|---|---|---|---|
| **12 Nov.** Security first: keys in clear text give the keys to the kingdom; agents should not hold keys, a broker should | in the cloud the passwords and keys are Kubernetes Secrets (k3s encrypts them), made inside the cluster, mounted into the pods as files; no private key is in the repository (`make verify` looks for them). At the edge the producer holds its Kafka client key and the laptop its WireGuard key as plain files in `.secrets/edge`, which only this user can open. A key broker was not built | built in the cloud, not at the edge | section 7 |
| Control plane and data plane must not be mixed; telemetry belongs to the control plane | three groups kept apart: data, telemetry and scaling, management | built | section 12 |
| Separate networks for observability and for data | separated by 26 NetworkPolicies, not by separate networks | partly | section 12 |
| Data diode: data flows one way only | not built; the exactness design needs the answers (the spool deletes an event only after Kafka confirms it) | not built, on purpose | section 12 |
| One health signal is fragile; watch the watcher with a different signal | `make health`: six routes, none of which needs Prometheus (Docker, the handshake, the probe, the producer's numbers, the REST API through the tunnel, Kubernetes), one verdict, and it says when the monitoring is down. A person has to run it: nothing runs it by itself | built as a command and run on a real site: OPERATING, and DEGRADED in five situations (README section 8) | sections 11, 12; runbook section 12 |
| A health check that wrongly removed healthy servers caused a cascade; a human should approve a large shutdown | no signal switches a machine off; a person runs every machine-level command; a false signal not tested | reasoned, not tested | section 12 |
| Blast radius, failure domains, test small first, blue-green | two sites and a default deny; no canary, no blue-green | partly | sections 9, 12 |
| Back pressure, retry storm, short circuit | waits that grow to 15 seconds with randomness; the source stops when the spool is full; a circuit breaker (open after 3 failures, a trial of 10 events, slow start 10, 40, 160, 500); no rate limit on the REST API | built; the circuit breaker was seen opening and closing on a real site four times (`evidence/breaker-log.txt`, `evidence/drill-600-breaker-log.txt`) | section 12 |
| Look for coupling, explicit and implicit, and diagram it | the table and the diagram | built | section 12 |
| Business continuity: written steps and alternatives | the runbook; the edge keeps working through a cloud outage; no second path for the events | partly | runbook, sections 2 to 6 |
| The FAA case: a backup nobody checked | the "designed, not run" rows, and four hand tests to check them, which were run on 4 December 2026 (one found a missing alert, now added) | partly: the other rows were not run | section 12, runbook section 9 |
| In the risk section: do I operate, run degraded, or shut down gracefully | the columns of runbook section 2; the Integrity Packet repeats them; `make health` answers it for the state the system is in now (OPERATING, DEGRADED, STOPPED) | built; `make health` was run on a real site | section 8; runbook section 12 |
| Multiple paths for control and for data | management has two ways (the SSH forward does not use the tunnel); data has one | partly | section 3 |
| **19 Nov.** "Two or more places" means physical locations | the laptop and AWS us-east-2 | built | README section 1 |
| Open ports on AWS: easy, insecure, fragile, hard-coded endpoint | rejected | rejected | section 2 |
| A gateway or shim: secure, but scalability and coupling, to be listed as a risk | built (A); the limits are listed | built | sections 2, 3 |
| The edge writes to S3, the object name is the event id | option C | not built | section 2 |
| An overlay network or SD-WAN (Headscale, ZeroTier, Calico) | option B, and where to switch to it | not built | sections 2, 3 |
| Kafka spread across the WAN works but is expensive | one Kafka, in the cloud | built | section 5 |
| Egress costs; ingress is free | the direction of the data; the two small flows that go out | built | section 5 |
| Encrypt at rest, in transit and in use; encrypt before upload and keep the keys | in transit and at rest in the cloud done; the disk keys are AWS's; nothing is encrypted by the application before it is stored; "in use" not done | partly | section 7 |
| Decouple deployment from hardware until the last moment; no hard-coded addresses | names, not addresses; one place where a name becomes an address; `make verify` checks | built | section 6 |
| Spell out the downsides; AI can list trade-offs but cannot decide | sections 3 and 9; the Integrity Packet and the AI guidance log say who proposed and who decided | built | sections 3, 9 |
| Several architectures and their trade-offs, for the risk section | A, B, C and the open-port option | built | section 2 |
| Golden Dome: decisions at the edge when the cloud is out of reach; not everything tied to one cloud | the edge keeps working alone and keeps its events; it decides nothing. The cloud is one site, still one target; a second cloud site is not built | partly | sections 3, 8, 9 |
| The interview: the architecture, the trade-offs, the layers (provisioning against deploying) | sections 2, 3 and 6 | built | sections 2, 3, 6 |
| **3 Dec.** Scaling on the queue depth, and on more than one signal | one signal, CPU; lag exists and is not used, with the reason | partly | section 10 |
| Scale-down behavior | waits 60 seconds, then one pod every 30 seconds; Kubernetes's default wait is 5 minutes | built; seen scaling by itself in CA4 (`evidence/hpa-events.txt`), not a planned test | section 10 |
| Time-based scaling (16 hours a day, five days a week) | not for the pods; the whole site exists only while it is used | partly | section 5 |
| What happens when monitoring goes down: take it down, keep running, or a monitor on the monitor | keep running, blind for a while; no second monitor; `make health` still answers and says the monitoring is down | reasoned, then watched on a real site on 4 December 2026 | section 11 |
| A monitor on a monitor multiplies the failure rates; check for new coupling each time | no second monitor; the coupling table is the check | built | sections 11, 12 |
| The cost of managing your own stuff against the cost of a failure; OpEx against CapEx | the laptop is hardware I own, AWS is rented by the hour, and only what must always be reachable is rented, and only while the site exists; no figures | reasoned | sections 5, 8 |
| Egress: where it happens; Kafka across a boundary is noisy | the REST answers and the acknowledgements; one broker; `make egress` measures both directions | built; `make egress` was run on a real site (`evidence/egress.txt`) | section 5 |
| A message bus in the cloud with consumers at home means paying for every message | the bus and every consumer are in the cloud | built | section 5 |
| Resilience against cost when choosing where the bus lives | Kafka and MongoDB are in the cloud because a laptop sleeps; the edge produces and buffers | built | sections 3, 8 |
| Zombie machines: report what runs, check after destruction, automate it, alert on what bills | `make scan` (end of `make destroy`, or alone); no billing alarm | partly | section 5 |
