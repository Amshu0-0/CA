# CA4 design: the options, the choice, and what the choice costs

This page is the reasoning behind the two sites. [`README.md`](README.md) says what was built and how to run it; [`runbook.md`](runbook.md) says what a person does when it breaks. This page says what else could have been built, why this was chosen, and what it gives up. It is the source for the risk section of the Integrity Packet.

**How to read the labels.** *Built* means it is in this folder. *Measured* means a number I got by running a program in a sandbox (not on the laptop and not on AWS). *From class* means the professor said it on Nov 19 and I wrote it down; I did not install or test it. *Not tested* means exactly that.

## 1. The decision in one paragraph

The edge site (a laptop with Docker) and the cloud site (k3s on AWS) are joined by **one WireGuard tunnel that ends on a small gateway machine inside the VPC**. The producer on the laptop talks to Kafka and the REST API **by name** (`kafka.ca4.internal`, `api.ca4.internal`), through that tunnel. Kafka is in the cloud only; no broker is ever on the laptop. Every event is written to a disk spool on the laptop first and removed only when Kafka has confirmed it, so a cut tunnel delays events and does not lose them. This is the right size for **one** edge site. It is not the right design for ten, and section 3 says where the line is.

## 2. Three ways to connect the sites

| | **A. WireGuard tunnel to a gateway** (built) | **B. An overlay network** (Headscale or ZeroTier; Calico inside Kubernetes) (not built) | **C. The edge writes to S3, the cloud loads it** (not built) |
|---|---|---|---|
| How it works | one tunnel, one gateway machine, one route in the VPC; the laptop reaches the cloud subnet as if it were local | every machine runs a small client and joins a virtual network that a controller manages; they all see each other on one address space, wherever they are | the producer puts each event in a bucket under a name made from its event id; a job in the cloud reads the bucket and feeds Kafka or MongoDB |
| Good | small and easy to explain; key-based; only one UDP port is open; the cloud stack from CA3 stays as it was (Kafka with mutual TLS, the same policies); I can cut it on purpose and watch | adding a site is one more client, not a new gateway and a new address range; encryption is built into the network; no machine is a funnel for all traffic; the software never sees the hardware layout (this is what the professor asked us to look at) | no inbound port at all on the cloud side; the bucket is the persistent spool (the same name twice is the same object, so a repeat cannot create a second copy); ingress is free |
| Bad | the gateway is one machine, so one funnel and one single point of failure; every new edge needs an address and a key added on the gateway; the producer cannot do anything without the tunnel (the coupling moved, it did not go away) | one more service to run and to keep alive (the controller); more parts for one laptop; the laptop's client and the cluster's clients must all agree; it makes it easy to spread Kafka across the cloud boundary, which is the expensive thing (section 5) | the pipeline is no longer live: a loader polls the bucket, so there is a delay; the laptop needs AWS credentials that must be locked down; one object per event means one request per event (72,000 an hour at 20 events a second, and S3 charges per request: I did not look up the price); Kafka is no longer what the edge talks to, so the clients, the TLS, and the exactness design all change |
| Status | built, but never deployed (README section 8) | from class and from reading; **not installed, not tested** | from class; **not installed, not tested** |

On Calico: as far as I understand it, it is the network layer of a Kubernetes cluster. A laptop that only runs Docker Compose is not part of that cluster, so Calico alone would not reach the edge. I did not test that either.

## 3. Why A, and where it stops being the right choice

The professor's point on Nov 19, in my words: with one machine at the edge, a plain secure tunnel is enough, and an overlay network is not worth its extra parts; with two or three more machines, the work of connecting them is what an overlay network does for you. I chose A because CA4 has one edge site, because it keeps the CA3 security work unchanged, and because the failure I have to show (cut the tunnel) is easy to cause and to explain.

What I accept by choosing A, and what the Integrity Packet must say:

- **Scalability.** The tunnel range is a `/30`: two usable addresses, one for the gateway and one for the laptop. A second edge does not fit. This is the limit the professor named in class (more producers need more addresses on the gateway).
- **One funnel.** All edge traffic crosses one `t3.micro` gateway in one availability zone. If it stops, the tunnel stops. The edge keeps working (it keeps its events), but nothing reaches the cloud until the gateway is back. How fast the gateway can forward was **not measured**. The producer's own load is small: about 46 KB per second (0.37 megabit), section 5.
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

**Direction matters for the bill.** From AWS's own pages: data into AWS is free (the architecture blog, "no charge for inbound data transfer across all services in all Regions"), and the first 100 GB a month going out to the internet is free (the EC2 pricing page). I did **not** get the price per GB above that from AWS, so none is quoted here; look it up before putting a cost in the report.

What goes **into** the cloud: the events (165 MB an hour). Free.

What goes **out** of the cloud to the laptop, through the gateway's public address, and so counts as going out: Kafka's confirmations and handshakes, the answers of the REST API, and Prometheus reading the producer's numbers. All of it is small; **I did not measure it**. Even so, 100 GB is far above anything the drill sends.

**The expensive mistake is the one the professor warned about:** putting a Kafka broker on each side of the boundary, so the brokers copy data to each other for as long as they run. This design has **one** Kafka, in the cloud. Nothing replicates across the tunnel. If a second site ever needs its own broker, that is the moment to look at the cost again.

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
| **In transit** | WireGuard around everything between the two sites; inside it, Kafka with mutual TLS and the REST API over HTTPS with a login; inside the cluster, the TLS of CA3 | nothing missing here that I know of |
| **At rest, cloud** | every disk of every machine is encrypted (`encrypted = true` in Terraform); k3s encrypts the Kubernetes Secrets (`secrets-encryption: true`) | no key of mine is set in the code, so the disks use the account's default disk key, which **AWS manages and holds**. The professor's advice is to encrypt the data yourself before it goes in and to keep the keys. That is not done at the application level: the events are stored as plain documents in MongoDB, on an encrypted disk |
| **At rest, edge** | nothing of mine | the spool is a plain SQLite file in a Docker volume. It is only as protected as the laptop's own disk encryption. I did not check whether FileVault is on |
| **In use** | nothing | memory encryption (Intel and AMD offer it) was named in class; not used |

## 8. What happens when each part fails

[`runbook.md`](runbook.md) section 2 is the table: for each failure it says what keeps running, what is degraded, what stops and how, and how it comes back. In one sentence each: when the **tunnel** is cut the edge keeps its events and the cloud keeps running; when the **gateway** stops it is the same, and the Elastic IP lets the laptop find it again by itself; when **Kafka, the processor, MongoDB or the REST API** stop, Kubernetes starts them again and the events wait on the edge disk or in Kafka; when the **server machine** stops the Kafka door is closed until it is back; when an **agent machine** stops, MongoDB stays down until that machine returns, because its disk is on it.

Single points of failure that are still in the design: the gateway, the k3s server (one control plane), the one Kafka broker, the one MongoDB. The first drill (the tunnel) is built to show that the edge survives a cut. The others were designed and **not run**.

## 9. Gaps I know about

- **No alert reaches a person.** Prometheus evaluates `EdgeSiteUnreachable`, `EdgeBacklogGrowing` and `CloudNotStoring`, but there is no Alertmanager, so nothing sends a message. In the drill the alert is read from Prometheus's own API. A human in the loop means a person looking at Grafana or running `make tunnel-status`.
- **The monitoring runs in the cloud.** If the whole cloud site is gone, no alert fires. The probe on the laptop is the view from outside.
- **Nothing here has run on a real cloud.** README section 8 lists exactly what was and was not run. The first deployment is the first real test, and some of what it finds will be bugs in this folder.
- **The hosts-file trick is the least certain piece.** The producer finds the names because it shares the tunnel container's network, and Docker should share that container's hosts file with it. I believe it does; I have not run it. `make edge-up` checks it straight away and stops with a clear message if the names do not resolve.
