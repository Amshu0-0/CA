# Integrity Packet — CA4

**Owner: Amshu Wagle. I own this outcome.**

## Outcome

I took the CA3 pipeline (producer → Kafka → processor → MongoDB → REST API) and spread it over two sites that one tunnel joins. The edge site is my laptop: Docker Compose runs the producer and a WireGuard container. The cloud site is a k3s cluster on AWS (`us-east-2`) that runs Kafka, the processor, MongoDB, the REST API and the monitoring, plus one extra machine, the WireGuard gateway. Terraform and Ansible build the cloud site, `make edge-up` starts the edge, and `make deploy` does all of it with one command. `make destroy` removes both sites and then scans AWS to prove that nothing is left.

The point of CA4 is the failure drill: the tunnel is cut for three minutes (once for ten) while the producer keeps running, and afterwards the cloud site must hold every event exactly once. I built the cloud site three times and ran that drill on each build: on 1 December, on 2 December from a clean clone of the repository, and on 4 December, the build that the video shows. The third build ran the final code, with a circuit breaker in the producer's shipper and `make health`, a command that gives one verdict (OPERATING, DEGRADED or STOPPED) from six signals that do not need the monitoring. On that third build I also cut the tunnel for ten minutes (C14), stopped the gateway machine and started it again (C17), tried Kafka's door with and without a client certificate (C3), and destroyed the whole build at the end, with a scan of AWS that found nothing left (C8).

What CA4 adds, by grading category (the weights are the assignment's), and where this packet proves it:

| Category | What was built | Claims |
|---|---|---|
| Design and architecture (20%) | two sites and one tunnel with the address ranges in a diagram ([README.md](README.md), section 1); three ways to connect the sites compared, with what each costs ([design.md](design.md)); the layers (what provisions, what deploys, where a name becomes an address); what is coupled to what, and the egress that the tunnel carries (measured) | C1, C4, C15 |
| Connectivity and security (15%) | one WireGuard tunnel; from outside it the Kubernetes API and both node ports give no answer; Kafka's door for the edge with mutual TLS (a client without a certificate is refused, tried for real); the REST API with a login; 26 NetworkPolicies; names instead of addresses; the disks, the Kubernetes Secrets and the laptop checked for encryption at rest | C1, C3, C4, C15 |
| Deployment automation (15%) | `make deploy` from a clean clone and again after a destroy; a second run that changes nothing; `make destroy` with a scan of AWS, three times | C7, C8 |
| Resilience and runbooks (25%) | the tunnel drill with its alert and its probe, three times, and once with a cut of ten minutes; a circuit breaker in the shipper; `make health` and its verdicts; Kafka, MongoDB, the monitoring and the gateway machine stopped on purpose; the runbook ([runbook.md](runbook.md)), done by hand; the video | C5, C6, C11, C12, C13, C14, C17 |
| Documentation (10%) and Integrity Packet (15%) | this packet, [ai-guidance-log.md](ai-guidance-log.md), the README, the runbook, the design page, and `make verify`, which checks that they agree with the repository | C9, C10 |

The goal was not that the pipeline ran once. It was that each property comes with evidence that would convince another engineer: the numbers are saved in `evidence/` as the terminal printed them, the drill counts every event instead of sampling, and the documents say what was not run. [README.md](README.md) explains how to run everything; this packet explains why I believe it works, and where it may not.

**Demo video:** https://youtu.be/q9CzaNYIVP4 (YouTube, unlisted, 3 minutes 50 seconds). It follows the operator's path on the third build: `make health`, the alert, the runbook, `make tunnel-up` and the exact count.

## How to read a claim

Every claim below has the same lines: the assumptions it rests on (the table *Assumptions* has them), the evidence files, the command that makes the evidence, the result, the risk that remains, and *Verified by Amshu*. Then come the lines that prove it, copied out of the evidence files.

- **Verified by Amshu** says only what I did myself: I ran the command on my own computer, against my own AWS account, and saved its output as the file named (or, where the claim says so, I saw it in my Terminal and did not save it). It does not mean that I checked every sentence that Claude wrote around the evidence. The AI log says which checks were done by Claude alone, in a copy of the repository and not on my cluster.
- **The lines that prove it** are copied from the evidence files by a script. The file name is in the line above each box, the link under the box opens the whole file, and `make verify` checks that every quoted line is really a line of that file.
- The evidence comes from three lifetimes of the cloud site. The first (1 December) ran the code of my first commit, so its drill uses the older wording of the drill's report; its files are in [evidence/first-site/](evidence/first-site/). The second (2 December, from a clean clone of the repository) is in [evidence/second-site/](evidence/second-site/). The third (4 December) is in [evidence/](evidence/) itself; it ran the final code, including the circuit breaker and `make health`, which did not exist on the first two. The packet says which build a file belongs to when it matters.
- Before any evidence was committed, `make scrub` took my home folder, public addresses and account digits out of it (claim C10).
- Times: I work in central time (UTC minus six hours), and the saved files show UTC, so a test of the evening of 4 December has the date 5 December inside its file.

## Claims

### C1. One WireGuard tunnel joins the two sites, and from outside it the Kubernetes API and both node ports give no answer

- **Assumptions:** A1 (my AWS user), A2 (my internet address can change), A3 (Docker Desktop's Linux has WireGuard), A6 (one network, one Mac, once per build).
- **Evidence:** [tunnel-proof.txt](evidence/tunnel-proof.txt) (third build), [second-site/tunnel-proof.txt](evidence/second-site/tunnel-proof.txt) (second build) and [first-site/tunnel-proof.txt](evidence/first-site/tunnel-proof.txt) (first build). `make verify` reads the Terraform files for the same rules: no inbound rule is open to `0.0.0.0/0`, the node ports are opened to the tunnel range only, and the route for the tunnel range points at the gateway.
- **Validation:** `make tunnel-proof`. It has six parts: the tunnel as the laptop sees it, which addresses use it, where a break would be, mutual TLS to Kafka's door, the REST API through the tunnel, and the same cloud addresses tried from outside the tunnel.
- **Result:** the laptop's WireGuard interface shows a handshake a few seconds old with one peer, the gateway, whose allowed addresses are the gateway's tunnel address (`/32`) and the cloud subnet (`/24`) and nothing else. From outside the tunnel the Kubernetes API (6443), the REST node port (30080) and the Kafka node port (30092) give no answer; SSH (22) answers, because the firewall lets in my own address. All three builds gave the same result.
- **Risk that remains:** the test from outside runs from my own address, the one the firewall lets in, so it shows what is closed to me and not what a third address sees (the rules were read in the Terraform files and checked by `make verify`, not tried from a second address). The WireGuard port is UDP and is not probed, because a UDP port that stays silent looks the same whether it is open or closed. Everything ran on one home network, behind its NAT. One gateway is one point of failure, and the tunnel range is a `/30`, which holds exactly two addresses: a second edge site needs a wider range, a second peer and its own run name ([design.md](design.md), section 4). I did not test WireGuard's cryptography; I rely on its published design ([WireGuard protocol](https://www.wireguard.com/protocol/)).
- **Verified by Amshu:** I ran `make tunnel-proof` on my own computer against my own AWS account, on each build of the cloud site, and saved the output in the three files above (each file holds the last run on that build).

The lines that prove it (third build):

<!-- from: evidence/tunnel-proof.txt -->
```text
     allowed ips: 10.99.1.1/32, 10.20.1.0/24
     latest handshake: 2 seconds ago
...
   server  Kubernetes API  6443                                   no answer (closed or filtered)   as expected
   server  REST node port  30080                                  no answer (closed or filtered)   as expected
   server  Kafka node port 30092                                  no answer (closed or filtered)   as expected
...
   server  SSH 22 (administration, from the admin address only)   answers                          as expected
...
RESULT: PASS - the tunnel carries traffic, TLS and the REST API work through it, and nothing else reaches the cloud site from outside
```

📄 [View the full text file: tunnel-proof.txt](evidence/tunnel-proof.txt)

### C2. An event made on the laptop travels through the tunnel to Kafka, the processor and MongoDB, and the REST API returns it

- **Assumptions:** A5 (the 5,000-row sample), A6.
- **Evidence:** [smoke.txt](evidence/smoke.txt) (third build), [second-site/smoke.txt](evidence/second-site/smoke.txt) (second build) and [first-site/smoke.txt](evidence/first-site/smoke.txt) (first build).
- **Validation:** `make smoke`, a test in six steps. It checks that the stack is running, sends one event with a unique trace id from the edge, reads it back from Kafka, finds the processor's log line with the same partition and offset, finds the record in MongoDB, and fetches it through the REST API.
- **Result:** on the third build the event went from the producer on the laptop, through the tunnel, into Kafka (partition 1, offset 809), through the processor and MongoDB, and out of the REST API in 50 seconds (a run of 3,000 events that I had started before the test was still sending, which is why it took longer than on the other builds). At that moment the consumer group was behind by 0 on every partition. On the second build the same test passed in 24 seconds and on the first in 21 seconds.
- **Risk that remains:** one event proves the path, not that none is lost under load (the drill counts 5,200 for that, C5). The smoke event carries the field `site: cloud` although it is sent from the edge (`producer/producer.py` fixes it); that is cosmetic and I left it. The data are copies of the same 5,000 rows (A5). The test ran once per build, and the third build's smoke output still says "2 processor pod" (the wording was fixed afterwards: `plural` in `scripts/ca4lib.py`).
- **Verified by Amshu:** I ran `make smoke` on all three builds and saved the output of each.

The lines that prove it (third build):

<!-- from: evidence/smoke.txt -->
```text
      trace id: smoke-1205-005631-9752
...
      Kafka stored the event in partition 1 at offset 809 of topic network-flows
...
      consumer group processor: partition 0 at 1022 of 1022 (behind: 0), partition 1 at 1083 of 1083 (behind: 0), partition 2 at 1096 of 1096 (behind: 0)
...
      the collection holds 3201 records in total
...
      answer: HTTP 200
...
RESULT: PASS - event smoke-1205-005631-9752 went edge producer -> tunnel -> Kafka (partition 1, offset 809) -> processor -> MongoDB -> REST API in 50 s
```

📄 [View the full text file: smoke.txt](evidence/smoke.txt)

### C3. Kafka's door for the edge needs the tunnel and a client certificate, and the REST API needs a login

- **Assumptions:** A7 (the node port keeps the caller's address, so the NetworkPolicy can name the tunnel), A6.
- **Evidence:** [tunnel-proof.txt](evidence/tunnel-proof.txt) (parts 4 and 5), [rest-demo.txt](evidence/rest-demo.txt) (third build, the last run), [film-rest-demo.txt](evidence/film-rest-demo.txt) (third build, the run in the video), [second-site/rest-demo.txt](evidence/second-site/rest-demo.txt) (second build) and [first-site/rest-demo.txt](evidence/first-site/rest-demo.txt) (first build). For the refusal of a client without a certificate: [kafka-no-client-cert.txt](evidence/kafka-no-client-cert.txt) (third build, Kafka's door tried with and without a client certificate).
- **Validation:** `make tunnel-proof` and `make rest-demo`. The second prints where the REST API is, the path to it and its security, then five calls: `/health` without a login, `/stats` without and with a login, a run count, and `/alerts`. The test of the door without a certificate is a short program that Claude wrote and that I ran in my Terminal on the third build; it is now `scripts/check-no-client-cert.py`, with its tests in `tests/test_check_no_client_cert.py` (the file in the repository adds comments, an exit code and an optional wait setting; the saved output is that of the run in my Terminal).
- **Result:** through the tunnel, the laptop opens a TLS 1.3 connection to `kafka.ca4.internal:30092` and checks the server certificate against the stack's own certificate authority, and the laptop shows its own client certificate. The REST API answers `/health` without a login (200), refuses `/stats` without one (401) and answers it with one (200). The node ports answer nothing from outside the tunnel (C1). The NetworkPolicy `kafka-external-ingress` lets only the tunnel range (`10.99.1.0/30`) reach Kafka's external port 9095, and the Kafka Service uses `externalTrafficPolicy: Local`, which keeps the caller's own address instead of replacing it with the node's, so that the policy can see it; `make verify` checks both settings. The door was then tried twice through the tunnel on the third build: with the laptop's client certificate the TLS handshake finished and the broker kept the connection open (`ACCEPTED`), and with no client certificate the broker answered with the TLS alert `bad certificate` (`REFUSED`), which is what `ssl.client.auth=required` is meant to do.
- **Risk that remains:** a client without a certificate was refused (the last quote below); a connection from outside the tunnel range being refused by the NetworkPolicy was not tried, and both tries came from my laptop through the tunnel, so the test shows the certificate rule and not the policy. A client with a certificate from another authority was not tried either. Kubernetes says that when an address is rewritten on the way in, it is not defined whether that happens before or after a policy is applied, and that the result depends on the network plugin ([Network Policies](https://kubernetes.io/docs/concepts/services-networking/network-policies)). It worked on k3s with `externalTrafficPolicy: Local`, and I rely on that, not on a rule of Kubernetes ([source IP](https://kubernetes.io/docs/tutorials/services/source-ip/)). Kafka's own documentation says that `ssl.client.auth=required` makes a client certificate mandatory ([Kafka SSL](https://kafka.apache.org/44/security/encryption-and-authentication-using-ssl/)); the run above is the evidence that it does here. There are no Kafka access rules per topic: any client with a certificate from the stack's authority can read and write every topic. The REST API has one login.
- **Verified by Amshu:** I ran both commands on my own computer: `make tunnel-proof` on all three builds, and `make rest-demo` on each build ([rest-demo.txt](evidence/rest-demo.txt) holds the last run of the third build, [film-rest-demo.txt](evidence/film-rest-demo.txt) the run of the video). I also ran the check of Kafka's door with and without a certificate on the third build and saved its output ([kafka-no-client-cert.txt](evidence/kafka-no-client-cert.txt)).

The lines that prove it:

<!-- from: evidence/tunnel-proof.txt -->
```text
   TLS handshake ok: TLSv1.3, TLS_AES_256_GCM_SHA384
...
   the laptop showed its own client certificate: Kafka accepts only clients that the stack CA signed
```

📄 [View the full text file: tunnel-proof.txt](evidence/tunnel-proof.txt)

<!-- from: evidence/rest-demo.txt -->
```text
  Security        HTTPS only (certificate of the stack CA, with the name api.ca4.internal); HTTP basic login on every path except /health and /ready;
...
  GET /health                                        without login -> 200  {"status":"ok"}
  GET /stats                                         without login -> 401  {"error":"login required"}
  GET /stats                                         with login    -> 200  {"collection":"flows","database":"ca4","documents":55605}
```

📄 [View the full text file: rest-demo.txt](evidence/rest-demo.txt)

<!-- from: evidence/kafka-no-client-cert.txt -->
```text
  with the laptop's client certificate: the TLS handshake finished on our side (TLSv1.3)
  -> ACCEPTED (the broker kept the connection open and waited for a Kafka request)
  without any client certificate: the TLS handshake finished on our side (TLSv1.3)
  -> REFUSED ([SSL: SSLV3_ALERT_BAD_CERTIFICATE] ssl/tls alert bad certificate)
...
RESULT: PASS - Kafka accepts the client that shows a certificate of the stack's CA and refuses the client that shows none
```

📄 [View the full text file: kafka-no-client-cert.txt](evidence/kafka-no-client-cert.txt)

### C4. The software holds names, not addresses: the edge reaches Kafka and the REST API by two names, and only the plan and the documents hold the cloud machines' addresses

- **Assumptions:** A3, A6.
- **Evidence:** [tunnel-proof.txt](evidence/tunnel-proof.txt) (part 4 prints the name, where it leads and the names in the certificate), [verify.txt](evidence/verify.txt) (the check), and [infra/config.yml](infra/config.yml), the file that holds the addresses and the two names.
- **Validation:** `make verify` (it fails if the gateway's, the server's or an agent's address is written in any file except `infra/config.yml` and the documents; it also checks that the certificate Job carries the same two names as the plan, and that the hosts entries lead both names to the server) and `make tunnel-proof`.
- **Result:** Kafka advertises `kafka.ca4.internal:30092`, and the REST API is called as `api.ca4.internal`. Both names are in the Kafka certificate (the line below) and are set for the REST certificate by the setup Job (`EDGE_ACCESS_NAMES`). A name becomes an address in one place, the `extra_hosts` lines of the tunnel container in `edge/docker-compose.yml`, which `make edge-up` fills from `infra/config.yml`; and `make edge-up` stops with a clear message if the names do not lead to the server. It worked on all three builds, and the producer found the names because it shares the tunnel container's network and hosts file.
- **Risk that remains:** the mapping is a hosts file in one container, not DNS. It works only because Docker shares that container's hosts file with the producer; I tried that on Docker Desktop for Mac and not on Linux or Windows. Ranges and the two tunnel addresses are still written in the firewall, in two NetworkPolicies and in the Prometheus target; `make verify` checks that they repeat the plan, and [design.md](design.md), section 6, lists these exceptions. Kafka is pinned to the server machine on purpose.
- **Verified by Amshu:** I ran `make verify` on my own computer and saved its output as [verify.txt](evidence/verify.txt); the tunnel proof is the one of C1.

The lines that prove it:

<!-- from: evidence/tunnel-proof.txt -->
```text
   name kafka.ca4.internal leads to 10.20.1.10
...
   server certificate (checked against the CA of the stack) names: kafka, kafka.ca4, kafka.ca4.svc, kafka.ca4.svc.cluster.local, kafka-headless.ca4.svc.cluster.local, kafka-0.kafka-headless.ca4.svc.cluster.local, localhost, kafka.ca4.internal, api.ca4.internal, 127.0.0.1
```

📄 [View the full text file: tunnel-proof.txt](evidence/tunnel-proof.txt)

<!-- from: evidence/verify.txt -->
```text
  ok    the certificate Job carries the same two names (EDGE_ACCESS_NAMES)
  ok    the tunnel container's hosts entries lead both names to the server's address, from the environment
...
  ok    the gateway's, the server's and the agents' addresses (10.20.1.5, 10.20.1.10, 10.20.1.11, 10.20.1.12) are written only in infra/config.yml and the documents
```

📄 [View the full text file: verify.txt](evidence/verify.txt)

### C5. When the tunnel is cut for three minutes, the edge keeps every event on its disk, and after the restore the cloud site holds each event exactly once

- **Assumptions:** A3, A4 (a clean cut stands for an outage), A5, A6, A8 (the laptop stays awake and has disk room).
- **Evidence:** the first build's drill, [first-site/drill-tunnel-drill-1202-031453.txt](evidence/first-site/drill-tunnel-drill-1202-031453.txt) and its `.json`; the second build's drill, [drill-tunnel-drill-1202-170030.txt](evidence/second-site/drill-tunnel-drill-1202-170030.txt) and its `.json`; the third build's drill, [drill-tunnel-drill-1205-015024.txt](evidence/drill-tunnel-drill-1205-015024.txt) and its `.json`. The third is the only one that ran with the circuit breaker (C11); its date in the file name is the UTC date, so 5 December, while it ran on the evening of 4 December (US Central time).
- **Validation:** `make drill-tunnel`. It starts a new run of 5,200 events at 20 per second, cuts the tunnel after 20 seconds with `wg-quick down wg0` inside the WireGuard container, keeps it down for 180 seconds, brings it back, waits until the edge disk is empty, and then asks the REST API for the count of that run (`GET /runs/<run>?expected=5200`). It makes 11 checks and prints `RESULT: PASS` only if all hold.
- **Result, first build:** the tunnel was down 183 seconds; the number of events that Kafka had confirmed stood still at 482 for the whole outage (the producer saw its connection to Kafka lost 11 seconds after the cut); the alert `EdgeSiteUnreachable` fired 23 seconds after the cut and cleared 11 seconds after the restore; 3,653 events waited on the edge disk at the end of the outage, the oldest for 183 seconds; the handshake and the Kafka connection came back 11 seconds after the restore and the disk was empty after 57 seconds; the cloud site holds 5,200 of 5,200 events, none missing, none unexpected.
- **Result, second build (clean clone, 2 December):** the tunnel was down 182 seconds; the alert fired 23 seconds after the cut and cleared 5 seconds after the restore; the edge disk was empty 57 seconds after the restore; the cloud site holds 5200 of 5200 events.
- **Result, third build (final code, 4 December):** the tunnel was down 185 seconds; Kafka confirmed nothing between 15 seconds after the cut and the restore (check 6); the alert fired 28 seconds after the cut and cleared 5 seconds after the restore; 3687 events waited on the edge disk at the end of the outage, the oldest for 184 seconds; the handshake came back 5 seconds and the Kafka connection 21 seconds after the restore; the cloud site holds 5200 of 5200 events, none missing. The line "edge disk empty after 57 s" in that report is not a measure of how fast the backlog drained: the producer was still making the last events of the run, and the disk held only 2 events 26 seconds after the restore (table of the report).
- **Risk that remains:** one kind of cut (a clean `wg-quick down`, not a lossy or half-open link), one length in these three runs (about three minutes; the spool holds 200,000 events, 2 hours 47 minutes at 20 per second, and what happens when it is full is designed and tested in a unit test, not run for real; a cut of ten minutes was run once more on the third build (C14)), one network. **No second copy arose in these three runs (0 dropped in each); the rule that drops a second copy first ran on the real stack in the cut of ten minutes (C14, 4 dropped).** It is also tested in the unit tests (`tests/test_shipper.py`, a lost confirmation gives a second copy and never a lost event; `tests/test_store_and_runs.py`, the same event twice is stored once). The first build's file was written by the first version of the drill, whose line `events made meanwhile` also counted 52 events that Kafka had confirmed just before the cut took effect; the number that counts is 3,653, the events that waited on the disk (mistake D in the AI log). The longest cut that was run is the one of C14, 604 seconds; nothing longer was tried.
- **Verified by Amshu:** I ran `make drill-tunnel` on all three builds, watched it end with `RESULT: PASS`, and saved the output of each.

The lines that prove it (first build):

<!-- from: evidence/first-site/drill-tunnel-drill-1202-031453.txt -->
```text
  the tunnel was down for     183 seconds
  alert EdgeSiteUnreachable  fired 23 s after the cut, and cleared 11 s after the restore
...
  after the restore           handshake after 11 s, Kafka connection after 11 s, edge disk empty after 57 s
...
  the cloud site holds        5200 of 5200 events, 0 missing
...
  ok        The cloud site holds every event, exactly once   (stored 5200 of 5200, missing 0)
...
RESULT: PASS - the tunnel was down for 183 seconds, the edge kept every event on its disk, and after the restore the cloud site holds all 5200 events exactly once
```

📄 [View the full text file: drill-tunnel-drill-1202-031453.txt](evidence/first-site/drill-tunnel-drill-1202-031453.txt)

The lines that prove it (second build):

<!-- from: evidence/second-site/drill-tunnel-drill-1202-170030.txt -->
```text
  the tunnel was down for     182 seconds
  alert EdgeSiteUnreachable  fired 23 s after the cut, and cleared 5 s after the restore
...
  after the restore           handshake after 5 s, Kafka connection after 16 s, edge disk empty after 57 s
...
  the cloud site holds        5200 of 5200 events, 0 missing
...
  ok        The cloud site holds every event, exactly once   (stored 5200 of 5200, missing 0)
...
RESULT: PASS - the tunnel was down for 182 seconds, the edge kept every event on its disk, and after the restore the cloud site holds all 5200 events exactly once
```

📄 [View the full text file: drill-tunnel-drill-1202-170030.txt](evidence/second-site/drill-tunnel-drill-1202-170030.txt)

The lines that prove it (third build):

<!-- from: evidence/drill-tunnel-drill-1205-015024.txt -->
```text
  the tunnel was down for     185 seconds
  alert EdgeSiteUnreachable  fired 28 s after the cut, and cleared 5 s after the restore
...
  events made meanwhile       3700  (6 of them were confirmed by Kafka just before the cut took effect; at the end of the outage 3687 waited on the edge disk, the oldest for 184 s)
  after the restore           handshake after 5 s, Kafka connection after 21 s, edge disk empty after 57 s
...
  the cloud site holds        5200 of 5200 events, 0 missing
...
  ok        Kafka confirmed nothing while the tunnel was down   (0 events were confirmed between 15 s after the cut and the restore)
...
  ok        The cloud site holds every event, exactly once   (stored 5200 of 5200, missing 0)
...
RESULT: PASS - the tunnel was down for 185 seconds, the edge kept every event on its disk, and after the restore the cloud site holds all 5200 events exactly once
```

📄 [View the full text file: drill-tunnel-drill-1205-015024.txt](evidence/drill-tunnel-drill-1205-015024.txt)

### C6. When the tunnel breaks, the alert fires within about half a minute, the probe names the tunnel, and a person can bring it back with `make` commands and the runbook

- **Assumptions:** A4, A6, A8.
- **Evidence:** the drill files of C5 and C14 (the alert and probe lines), [gateway-down-alerts.txt](evidence/gateway-down-alerts.txt) (`make alerts` with the gateway machine stopped, C17), [alerts-firing.txt](evidence/alerts-firing.txt) (what `make alerts` printed during a cut of the third build, with the pointer to the runbook), [health-degraded.txt](evidence/health-degraded.txt) (what `make health` said during that cut), [runbook.md](runbook.md) section 3, and the alert rules in [observability/prometheus.yaml](observability/prometheus.yaml).
- **Validation:** the drill asks Prometheus in the cloud for its active alerts through Prometheus's own HTTP API (`/api/v1/alerts`, which lists the alerts that are pending or firing; [Prometheus API](https://prometheus.io/docs/prometheus/latest/querying/api/), [alerting rules](https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/)) every few seconds, and prints the probe's verdict. `make verify` checks that every alert points to a section of `runbook.md` that exists, by number and title. By hand, the same cut and restore are `make tunnel-down`, `make tunnel-status`, `make alerts` and `make tunnel-up`.
- **Result:** the rule `EdgeSiteUnreachable` is `up{job="producer"} == 0` for 15 seconds, with Prometheus reading every 5 seconds. On the first build it fired 23 seconds after the cut and cleared 11 seconds after the restore; the probe said `TUNNEL` ("the gateway machine answers outside the tunnel, but nothing passes through it") and named `make tunnel-up`. On the second build it fired 23 seconds after the cut and cleared 5 seconds after the restore, and on the third build 28 and 5 seconds. In the cut of ten minutes (C14) it fired 23 seconds after the cut and cleared 5 seconds after the restore. With the gateway machine stopped (C17) it was firing when I looked, about two minutes after the stop; I did not time it. The same path was run by hand, outside the drill, on the second build (2 December: `make tunnel-down`, `make tunnel-status`, `make alerts`, `make tunnel-up`, `make rest-demo`, 1,800 of 1,800 stored; seen in my Terminal, not saved) and on the third build in the practice for the video, when `make alerts` printed the alert ([alerts-firing.txt](evidence/alerts-firing.txt)) and `make health` named the cut ([health-degraded.txt](evidence/health-degraded.txt)).
- **Risk that remains:** **no alert reaches a person.** There is no Alertmanager, so nothing is sent; a person has to look (Grafana, `make alerts` or `make tunnel-status`). Prometheus runs in the cloud site, so if the whole cloud site is gone no alert fires, and the probe on the laptop is the only view from outside. A sleeping laptop looks to the cloud like a cut tunnel. `EdgeBacklogGrowing` fired in the Kafka test and `EventsWaitingInKafka` in the second MongoDB test (C13); `CloudNotStoring` never fired, and I have not seen it do so.
- **Verified by Amshu:** I ran `make drill-tunnel` on all three builds, once more with a cut of ten minutes, and saved the output of each; I saw `make alerts` print the alert with the gateway machine stopped and saved it. I also ran the operator's path by hand on the second and the third build (see Result).

The lines that prove it (first build):

<!-- from: evidence/first-site/drill-tunnel-drill-1202-031453.txt -->
```text
  TUNNEL CUT +  23 s   tunnel DOWN   Kafka connected no    events made   944   confirmed   482   on disk   446 (oldest 22 s)   ALERT EdgeSiteUnreachable FIRING
...
  restored   +  11 s   tunnel up     Kafka connected yes   events made  4358   confirmed  1482   on disk  2876 (oldest 193 s)   alert EdgeSiteUnreachable cleared
...
  the probe said              TUNNEL: the gateway machine answers outside the tunnel, but nothing passes through it. Bring the tunnel up again: make tunnel-up
...
  ok        The probe pointed at the tunnel   (verdict: tunnel)
...
  ok        The alert EdgeSiteUnreachable cleared again   (cleared 11 s after the restore)
```

📄 [View the full text file: drill-tunnel-drill-1202-031453.txt](evidence/first-site/drill-tunnel-drill-1202-031453.txt)

The lines that prove it (third build, the drill):

<!-- from: evidence/drill-tunnel-drill-1205-015024.txt -->
```text
  TUNNEL CUT +  28 s   tunnel DOWN   Kafka connected no    events made  1007   confirmed   436   on disk   567 (oldest 28 s)   ALERT EdgeSiteUnreachable FIRING
...
  restored   +   5 s   tunnel up     Kafka connected no    events made  4238   confirmed   436   on disk  3789 (oldest 189 s)   alert EdgeSiteUnreachable cleared
...
  the probe said              TUNNEL: the gateway machine answers outside the tunnel, but nothing passes through it. Bring the tunnel up again: make tunnel-up
...
  ok        The probe pointed at the tunnel   (verdict: tunnel)
...
  ok        The alert EdgeSiteUnreachable cleared again   (cleared 5 s after the restore)
```

📄 [View the full text file: drill-tunnel-drill-1205-015024.txt](evidence/drill-tunnel-drill-1205-015024.txt)

What `make alerts` printed during a cut of the third build, and what `make health` said at the same time:

<!-- from: evidence/alerts-firing.txt -->
```text
"alertname":"EdgeSiteUnreachable"
"action":"Runbook: runbook.md, section 3 (Tunnel down). The edge keeps its events on disk, nothing is lost. Run: make tunnel-status"
...
"state":"firing"
```

📄 [View the full text file: alerts-firing.txt](evidence/alerts-firing.txt)

<!-- from: evidence/health-degraded.txt -->
```text
  Where it breaks (probe)      TUNNEL: the gateway answers outside the tunnel, nothing passes through it
...
VERDICT: DEGRADED - the pipeline still does its job and no event is lost, but not everything works:
  - the tunnel does not carry traffic although the gateway answers outside it: 542 events wait on the edge disk, the oldest for 27 s, and none is lost. Bring it up:  make tunnel-up
```

📄 [View the full text file: health-degraded.txt](evidence/health-degraded.txt)

### C7. One command builds both sites from a clean clone in about five minutes, and a second run changes nothing

- **Assumptions:** A1, A2, A9 (the images are public), A10 (Terraform's state is a local file).
- **Evidence:** [second-site/redeploy-noop.txt](evidence/second-site/redeploy-noop.txt) (second build, the second `make cluster-up`), [first-site/redeploy-changed.txt](evidence/first-site/redeploy-changed.txt) (first build, the second run after my internet address had changed), and the file `tunnel-proof.txt` of each build ([third](evidence/tunnel-proof.txt), [second](evidence/second-site/tunnel-proof.txt)), which the last step of `make deploy` saves, so that it exists only if the deploy got that far. **The times of the second and third deploys come from my Terminal and were not saved as a file.**
- **Validation:** `make deploy` in a fresh `git clone` (no `.secrets/`, no Terraform state, no evidence), then `make cluster-up` again in the same folder; and a second `make deploy` in that folder after the first site had been destroyed.
- **Result:** *seen in my Terminal, not saved:* in the clean clone `make deploy` ran from 09:12:40 to 09:17:38 on 2 December, 4 minutes 58 seconds by the clock: Terraform created 28 resources, Ansible ended with `failed=0` on the four machines, then the stack, the edge site and the proof followed, and the proof passed. The same command in the same folder after a destroy ran from 12:21:05 to 12:25:15 on 4 December, 4 minutes 10 seconds, with 28 resources and `failed=0` again. *Saved:* on the second build the second `make cluster-up` printed `No changes`, `Apply complete! Resources: 0 added, 0 changed, 0 destroyed.` and `changed=0` on all four machines. On the first build the second run (after my address had changed) updated three firewall rules in place and showed `changed=1` on the gateway every time; that was a fault of the Ansible role (mistake C in the AI log), fixed before the second build.
- **Risk that remains:** the first `terraform init` in a new folder prints nothing for one to two minutes (on the first build I pressed Ctrl-C once; the instructions now warn about it). A clean clone is not a clean AWS account: the vCPU limit, the key pair name and the Elastic IP limit of my account were enough, and another account may differ. Terraform's state is a local file in the folder that deployed, so only that folder can destroy (A10). The second run shows that nothing changed when nothing changed; I did not change a file and run it again. `make deploy` ran once per build, on one Mac.
- **Verified by Amshu:** I ran `make deploy` in a clean clone and again after a destroy, and watched both end with the proof passing. I saved the second `make cluster-up` of the second build (the lines below are the part of its output that holds no address or id) and the first build's equivalent.

The lines that prove it (second build, second run):

<!-- from: evidence/second-site/redeploy-noop.txt -->
```text
No changes. Your infrastructure matches the configuration.
Apply complete! Resources: 0 added, 0 changed, 0 destroyed.
...
ca4-agent-1                : ok=8    changed=0    unreachable=0    failed=0    skipped=1    rescued=0    ignored=0
ca4-agent-2                : ok=7    changed=0    unreachable=0    failed=0    skipped=1    rescued=0    ignored=0
ca4-gateway                : ok=14   changed=0    unreachable=0    failed=0    skipped=2    rescued=0    ignored=0
ca4-server                 : ok=13   changed=0    unreachable=0    failed=0    skipped=1    rescued=0    ignored=0
```

📄 [View the full text file: redeploy-noop.txt](evidence/second-site/redeploy-noop.txt)

The same step on the first build, after my address had changed:

<!-- from: evidence/first-site/redeploy-changed.txt -->
```text
  # aws_vpc_security_group_ingress_rule.from_admin["ssh"] will be updated in-place
  # aws_vpc_security_group_ingress_rule.gateway_ssh will be updated in-place
  # aws_vpc_security_group_ingress_rule.gateway_wireguard will be updated in-place
Plan: 0 to add, 3 to change, 0 to destroy.
...
ca4-gateway                : ok=14   changed=1    unreachable=0    failed=0    skipped=2    rescued=0    ignored=0
```

📄 [View the full text file: redeploy-changed.txt](evidence/first-site/redeploy-changed.txt)

### C8. One command removes both sites, and a scan of AWS finds nothing left that costs money

- **Assumptions:** A1, A10.
- **Evidence:** [first-site/destroy-scan.txt](evidence/first-site/destroy-scan.txt) (first build), [second-site/destroy-scan.txt](evidence/second-site/destroy-scan.txt) (second build), [destroy-scan.txt](evidence/destroy-scan.txt) (third build) and [scan-before.txt](evidence/scan-before.txt) (the scan on the running third site, before the destroy).
- **Validation:** `make destroy` stops the edge containers and wipes their disk, runs `terraform destroy`, and then runs `make scan`. The scan asks AWS directly, in `us-east-2`: the machines, disks, networks, subnets, firewalls, gateways, route tables and key pairs that carry the project tag; anything else that carries the tag in any AWS service; every kind of EC2 resource that carries the tag; and everything that costs money whether tagged or not (machines, disks, Elastic IPs, NAT gateways, load balancers).
- **Result:** the first build ended with `Destroy complete! Resources: 28 destroyed.` and `RESULT: CLEAN`. AWS's tag lists went on naming 19 deleted items for a while; the scan asked for each one directly, AWS said "not found", and the scan did not count them as leftovers. The second build ended with `Destroy complete! Resources: 28 destroyed.` and `RESULT: CLEAN`, and the third with `Destroy complete! Resources: 28 destroyed.` and `RESULT: CLEAN`. Run on the running third site, before the destroy, the scan said `LEFTOVERS FOUND`, as it must: it can see what it should.
- **Risk that remains:** the scan covers one region, `us-east-2`, and the kinds named above. AWS's tagging service does not list every kind of resource (for example IAM users and roles are not returned; [supported services](https://docs.aws.amazon.com/resourcegroupstagging/latest/APIReference/supported-services.html)), and the project creates none of them. A resource that someone creates by hand without the tag, in another region, and that is not one of the billable kinds, is not found. The scan prints the last four digits of my AWS account number, so the saved files are cut from the line `Destroy complete!` on and without that line. I did not read AWS's bill.
- **Verified by Amshu:** I ran `make destroy` on all three builds and saw the scan end `CLEAN` in my Terminal. I saved the part of each output that holds no address, id or account digits (the files above), and the scan before the destroy.

The lines that prove it (first build):

<!-- from: evidence/first-site/destroy-scan.txt -->
```text
Destroy complete! Resources: 28 destroyed.
...
            (AWS's tag list names 19 items that do not exist any more. Asked for each one directly,
...
RESULT: CLEAN - nothing tagged Project=CS5287-CA4 is left, and no billable resources are running in us-east-2.
```

📄 [View the full text file: destroy-scan.txt](evidence/first-site/destroy-scan.txt)

The lines that prove it (second build):

<!-- from: evidence/second-site/destroy-scan.txt -->
```text
Destroy complete! Resources: 28 destroyed.
...
RESULT: CLEAN - nothing tagged Project=CS5287-CA4 is left, and no billable resources are running in us-east-2.
```

📄 [View the full text file: destroy-scan.txt](evidence/second-site/destroy-scan.txt)

The lines that prove it (third build):

<!-- from: evidence/destroy-scan.txt -->
```text
Destroy complete! Resources: 28 destroyed.
...
RESULT: CLEAN - nothing tagged Project=CS5287-CA4 is left, and no billable resources are running in us-east-2.
```

📄 [View the full text file: destroy-scan.txt](evidence/destroy-scan.txt)

<!-- from: evidence/scan-before.txt -->
```text
RESULT: LEFTOVERS FOUND - the resources listed above are still in AWS.
```

📄 [View the full text file: scan-before.txt](evidence/scan-before.txt)

### C9. The documents agree with the repository, and `make verify` and `make test` pass

- **Assumptions:** A6, A11 (what a reviewer needs).
- **Evidence:** [verify.txt](evidence/verify.txt) and [test.txt](evidence/test.txt).
- **Validation:** `make verify` runs 56 checks that read the files: the ranges do not overlap, Kafka's advertised name and the node ports agree, no address of a cloud machine is written outside the plan and the documents, every `make` command and every file that the README, the runbook and the design page name exists, every link works, the NetworkPolicy count in the README is right, the spool limit in the documents is what the code says, no key is in a file, and the saved evidence is clean (C10). `make test` runs the unit tests of the programs and scripts. GitHub runs both at every push (the workflow `CA4 checks`).
- **Result:** both passed on my computer on 5 December (the lines below), on the folder as it was before this packet and the AI log were added to it. After they were added I ran `make verify` again, and it passed (seen in my Terminal, not saved; the check of this packet is described in the AI log, row 30). The README, the runbook and the design page each state what ran on the real sites and what did not.
- **Risk that remains:** these checks read files and use stand-ins for MongoDB and Kafka, so they cannot show that a real program starts or that the cloud behaves; claims C1 to C8 are for that. A check can also pass in the sandbox where Claude works and fail on my Mac: `make verify` did that once, because my Mac had a Terraform state file that the sandbox never had (mistake E in the AI log).
- **Verified by Amshu:** I ran both commands on my own computer and saved the output ([verify.txt](evidence/verify.txt) and [test.txt](evidence/test.txt), the runs of 5 December).

The lines that prove it:

<!-- from: evidence/verify.txt -->
```text
RESULT: PASS - 56 checks, every one agrees
```

📄 [View the full text file: verify.txt](evidence/verify.txt)

<!-- from: evidence/test.txt -->
```text
235 passed in 21.92s
```

📄 [View the full text file: test.txt](evidence/test.txt)

### C10. The saved evidence and the documents contain no public address, EC2 host name, AWS id, 12-digit number, home folder path or key

- **Assumptions:** A6, A11.
- **Evidence:** [verify.txt](evidence/verify.txt) (the check below), `scripts/scrub-evidence.py` and `scripts/scrublib.py`, and `tests/test_scrub.py`.
- **Validation:** `make scrub` rewrites every text file of `evidence/` in place, and `make verify` fails if any such text is left in `evidence/` or in the three documents. Before CA4, the CA3 evidence was committed first and scrubbed after (CA3's failure E); in CA4 the order is the other way, and a file that cannot be scrubbed makes `make scrub` stop.
- **Result:** the check passed on 68 files. That run could not look at `verify.txt` and `test.txt`, because they are its own output and were saved after it; the folder now holds 70 files. The packet's own quotes are copied from the evidence files by a script that refuses a line that the scrub would change.
- **Risk that remains:** the scrub knows patterns, not secrets: a password printed in a saved line would pass if it looks like no pattern. The commands that I saved print no password (the REST login is read and never printed), and the files are only those named in the Evidence index. The scan's output carries the last four digits of the AWS account number, and the files above leave that line out. WireGuard's public keys appear in `tunnel-proof.txt`; they are public by design and belong to a site that has been destroyed. The repository is public.
- **Verified by Amshu:** I ran `make scrub` and `make verify` on my own computer before every commit of evidence.

The line that proves it:

<!-- from: evidence/verify.txt -->
```text
  ok    no text file of evidence/ holds a public address, an EC2 host name, an AWS id, a 12-digit number, a home folder path, or a key (68 files looked at)
```

📄 [View the full text file: verify.txt](evidence/verify.txt)


### C11. When Kafka stops confirming, the shipper opens a circuit breaker after three failures in a row and sends only small trials, and the first confirmed trial closes it

- **Assumptions:** A4, A6, A12 (the numbers of the breaker).
- **Evidence:** [breaker-log.txt](evidence/breaker-log.txt) (the producer's own log during the third build's drill, C5), [drill-tunnel-drill-1205-015024.txt](evidence/drill-tunnel-drill-1205-015024.txt) (the report of the same run), the producer's logs of three more cuts ([kafka-down-breaker-log.txt](evidence/kafka-down-breaker-log.txt), Kafka stopped, C13; [drill-600-breaker-log.txt](evidence/drill-600-breaker-log.txt), ten minutes, C14; [gateway-down-breaker-log.txt](evidence/gateway-down-breaker-log.txt), the gateway machine stopped, C17), [health-degraded.txt](evidence/health-degraded.txt) (`make health` during an earlier cut of the same build, with the breaker open), and the unit tests in `tests/test_shipper.py`.
- **Validation:** the shipper (`producer/shipper.py`) counts the failures in a row. At three it opens the breaker. The pauses between attempts keep the growth they had before (up to 15 seconds, with randomness), and each attempt after a pause is a trial of only 10 events. The first trial that Kafka confirms closes the breaker, and the batch then grows by a factor of four after each confirmed batch (10, 40, 160, 500). Nothing is dropped: the events stay on the disk until Kafka confirms them. The breaker writes one line to the producer's log when it opens and one when it closes, and sets the gauge `producer_breaker_open`. This is my answer to the professor's point about back pressure and a retry storm when a failed service comes back (12 and 19 November). After the drill I read the producer's log with `docker logs ca4-edge-producer`, keeping the lines about confirmations, connections and the breaker.
- **Result:** in the third build's drill the producer lost its Kafka connection 11 seconds after the cut. The breaker opened at 01:51:18 UTC, on the third failure in a row (about 20 to 25 seconds after the cut: the log has clock times and the report has seconds from the cut, and I did not tie the two together). While the tunnel stayed down every trial of 10 events failed and its events stayed on the disk. After the restore the next attempt connected at 01:54:19.435 and the breaker closed 0.37 seconds later, at 01:54:19.801, with the next batch set to 40. The report of the drill shows what followed: 21 seconds after the restore Kafka had confirmed 3,646 events, and 5 seconds later 4,663. The same two lines were written in three more cuts of the same build: in the Kafka test the breaker opened on the third failure and closed 0.42 seconds after the producer reconnected, after 23 failures in a row (C13); in the cut of ten minutes it opened on the third failure and closed 2.19 seconds after the reconnect, after 38 failures in a row (C14); and with the gateway machine stopped it opened on the third failure and closed 0.36 seconds after the reconnect, after 14 failures in a row (C17).
- **Does the breaker slow the recovery?** Not by its own pauses: it adds none, it only limits the size of a batch. The Kafka connection came back 21 seconds after the restore in the third build's drill and 21 seconds after it in the cut of ten minutes (C14); on the first two builds, which ran before the breaker existed, it came back 11 and 16 seconds after the restore. So the two recoveries with the breaker were slower than the two without it. (The gateway test, C17, is not comparable: its 19 seconds start when AWS accepts the start command, and the machine has to boot.) The pauses are random, between half of the capped value and all of it, and the last one before the reconnect in the drill was 13.5 seconds (`"retry_in":13.5` in the log), which is enough to explain a difference of that size. Four recoveries on one network cannot separate the breaker's effect from the randomness of the pauses: nothing in the logs shows a slowdown caused by the breaker, and the numbers do not rule one out.
- **Risk that remains:** the breaker was seen in four saved cuts (the drill, the Kafka test, the cut of ten minutes and the gateway test) and in a practice cut earlier the same day, whose log was replaced by the drill's and is not saved (I saw the same OPEN and CLOSED lines there); all of them were clean stops of one part, on one network. The numbers (three failures, a trial of 10, growth by four) are my choice and were not tuned; a lossy link, or a Kafka that comes back and goes away again, could open and close the breaker more often, and I did not try it. While it is open and Kafka is up but slow, trials of 10 events make the drain slower. The breaker is in the producer only: the processor and the REST API have none.
- **Verified by Amshu:** I ran the drill of C5 on the third build and saved the producer's log as [breaker-log.txt](evidence/breaker-log.txt); in a practice cut I also saw `circuit breaker OPEN` in my own `make health` ([health-degraded.txt](evidence/health-degraded.txt)). I took the producer's log of the other three cuts the same way, with `docker logs`, and saved it (the files named above).

The lines that prove it:

<!-- from: evidence/breaker-log.txt -->
```text
{"ts":"2026-12-05T01:51:05.608+00:00","level":"error","service":"producer","msg":"Kafka did not confirm a batch: the events stay on the disk and are sent again","count":4,"error":"SinkError","detail":"4 of 4 events were not confirmed by Kafka: [Error 7] RequestTimedOutError: Request timed out after 7999 ms","retry_in":0.9,"failures":1}
...
{"ts":"2026-12-05T01:51:18.122+00:00","level":"warning","service":"producer","msg":"circuit breaker OPEN: 3 failures in a row. The pauses grow up to 15 seconds, and each attempt after a pause is a trial of only 10 events until Kafka confirms one. Nothing is dropped: the events stay on the disk.","failures":3,"retry_in":3.3,"trial":10}
...
{"ts":"2026-12-05T01:54:05.603+00:00","level":"error","service":"producer","msg":"Kafka did not confirm a batch: the events stay on the disk and are sent again","count":10,"error":"KafkaTimeoutError","detail":"KafkaTimeoutError: Unable to bootstrap from kafka.ca4.internal:30092","retry_in":13.5,"failures":14}
{"ts":"2026-12-05T01:54:19.435+00:00","level":"info","service":"producer","msg":"connected to Kafka over TLS","broker":"kafka.ca4.internal:30092","topic":"network-flows"}
{"ts":"2026-12-05T01:54:19.801+00:00","level":"info","service":"producer","msg":"circuit breaker CLOSED: Kafka confirmed the trial of 10 events. The batches grow again (next 40), so the cloud site is not hit with a full batch the moment it comes back.","after_failures":14,"trial":10,"next_batch":40}
```

📄 [View the full text file: breaker-log.txt](evidence/breaker-log.txt)

### C12. `make health` gives one verdict from six signals that do not need Prometheus: OPERATING when the pipeline works, DEGRADED when something is broken and no event is lost

- **Assumptions:** A6, A13 (six signals from outside the thing they watch are enough to name the state).
- **Evidence:** [health.txt](evidence/health.txt) (events flowing), [health-degraded.txt](evidence/health-degraded.txt) (the tunnel cut), [kafka-down-health.txt](evidence/kafka-down-health.txt), [mongo-down-health.txt](evidence/mongo-down-health.txt), [mongo-retest-health.txt](evidence/mongo-retest-health.txt), [monitoring-down-health.txt](evidence/monitoring-down-health.txt), [gateway-down-health.txt](evidence/gateway-down-health.txt), [gateway-up-health.txt](evidence/gateway-up-health.txt) (Kafka, MongoDB twice, the monitoring and the gateway machine stopped, and the gateway machine started again) and the unit tests in `tests/test_health.py`.
- **Validation:** `make health` reads, from the laptop: the two edge containers (Docker), the age of the WireGuard handshake, the probe's verdict, the producer's own numbers (its connection to Kafka, the events waiting on the disk, the breaker), the REST API through the tunnel (`/health`, `/ready`, and the number of stored flows read twice, 5 seconds apart), and the pods in Kubernetes through the SSH forward. None of the six goes through Prometheus or Grafana, so it works when the monitoring is down. This is the professor's advice to watch the watcher with a different signal (12 November and 3 December). The verdict is the worst finding: STOPPED over DEGRADED over OPERATING, and every finding says what to type next.
- **Result:** while events flowed the verdict was OPERATING, with `Stored flows, read twice` growing (the first line below). With the tunnel cut it was DEGRADED: the probe said TUNNEL, the breaker was OPEN, 542 events waited on the edge disk, the REST API was "not asked (the way to the cloud is not open)", and the first finding named the command to type (`make tunnel-up`). With Kafka stopped it was DEGRADED with three findings; with MongoDB stopped, four (two of them worded wrongly, mistake Z) and, after the fix, three; with the monitoring stopped, one, and the pods of the pipeline stayed ready; with the gateway machine stopped, two, and the probe said `GATEWAY OR INTERNET`; about two minutes after the gateway machine was started it said OPERATING again. Each report named the broken part and what to check or type next.
- **Risk that remains:** the verdict STOPPED was never seen on the real site (a unit test covers it). The six signals can agree and still be wrong together, for example if the laptop's own clock or Docker lied. The report reads the stored count twice 5 seconds apart, so a run that has just ended looks like "not growing" (this is how the check is built; I did not see it on the real system). Only a person who runs the command sees the verdict; nothing sends it anywhere.
- **Verified by Amshu:** I ran `make health` on the third build while the system was idle, while events flowed and during a cut, and saved the last two ([health.txt](evidence/health.txt), [health-degraded.txt](evidence/health-degraded.txt)). I also ran it with Kafka, MongoDB, the monitoring and the gateway machine stopped, and after the gateway machine was started again, and saved those reports (C13, C17).

The lines that prove it:

<!-- from: evidence/health.txt -->
```text
  Where it breaks (probe)      OK: the tunnel carries traffic and the Kafka door of the cloud site answers
...
  Stored flows, read twice     452, then 553 after 5 s (growing)
...
VERDICT: OPERATING - every signal is fine.
```

📄 [View the full text file: health.txt](evidence/health.txt)

<!-- from: evidence/health-degraded.txt -->
```text
  Where it breaks (probe)      TUNNEL: the gateway answers outside the tunnel, nothing passes through it
  Producer, its own numbers    connected to Kafka: NO, 542 events waiting on the edge disk, circuit breaker OPEN
  REST API through the tunnel  not asked (the way to the cloud is not open)
...
VERDICT: DEGRADED - the pipeline still does its job and no event is lost, but not everything works:
  - the tunnel does not carry traffic although the gateway answers outside it: 542 events wait on the edge disk, the oldest for 27 s, and none is lost. Bring it up:  make tunnel-up
```

📄 [View the full text file: health-degraded.txt](evidence/health-degraded.txt)

### C13. Kafka, MongoDB and the monitoring were each stopped on purpose, by hand, while events flowed: the system said which part was broken, kept the events, and the part came back with one command

- **Assumptions:** A6, A14 (scaling a part to zero pods stands for that part failing).
- **Evidence:** Kafka stopped: [kafka-down-tunnel-status.txt](evidence/kafka-down-tunnel-status.txt), [kafka-down-health.txt](evidence/kafka-down-health.txt), [kafka-down-alerts.txt](evidence/kafka-down-alerts.txt), [kafka-down-breaker-log.txt](evidence/kafka-down-breaker-log.txt), [kafka-down-rest-demo.txt](evidence/kafka-down-rest-demo.txt). MongoDB stopped: [mongo-down-health.txt](evidence/mongo-down-health.txt), [mongo-down-alerts.txt](evidence/mongo-down-alerts.txt), [mongo-down-queries.txt](evidence/mongo-down-queries.txt), [mongo-down-pods.txt](evidence/mongo-down-pods.txt), [mongo-up-pods.txt](evidence/mongo-up-pods.txt), [mongo-down-rest-demo.txt](evidence/mongo-down-rest-demo.txt); and the same test again after the fix: [mongo-retest-health.txt](evidence/mongo-retest-health.txt), [mongo-retest-alerts.txt](evidence/mongo-retest-alerts.txt), [mongo-retest-lag.txt](evidence/mongo-retest-lag.txt), [mongo-retest-alerts-after-up.txt](evidence/mongo-retest-alerts-after-up.txt), [mongo-retest-alerts-after-up-2.txt](evidence/mongo-retest-alerts-after-up-2.txt), [mongo-retest-rest-demo.txt](evidence/mongo-retest-rest-demo.txt). The monitoring stopped: [monitoring-down-health.txt](evidence/monitoring-down-health.txt), [monitoring-down-smoke.txt](evidence/monitoring-down-smoke.txt), [monitoring-down-tunnel-status.txt](evidence/monitoring-down-tunnel-status.txt), [monitoring-down-alerts.txt](evidence/monitoring-down-alerts.txt), [monitoring-down-rest-demo.txt](evidence/monitoring-down-rest-demo.txt); and [prometheus-rules.txt](evidence/prometheus-rules.txt) (the four alert rules after the restart).
- **Validation:** `make kafka-down`, `make mongo-down` and `make monitoring-down` scale one part of the cloud site to zero pods, and `make kafka-up`, `make mongo-up` and `make monitoring-up` scale it back to one. The disks of Kafka and MongoDB are kept while they are scaled to zero (`persistentVolumeClaimRetentionPolicy: whenScaled: Retain`, which [Kubernetes documents](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/) as the default), so a part comes back with what it stored. For each test I started a run of events, stopped the part, looked with `make tunnel-status`, `make health` and `make alerts`, brought the part back, waited, and asked the REST API for the exact count of the run (`make rest-demo`, `expected=N`). The runbook (section 2) says in advance what each stop should do; these tests are the check of that table. They are the third kind of failure after the tunnel (C5): a part of the cloud site, with the tunnel and the edge fine.
- **Result, Kafka stopped (run `kdrill`, 3,000 events at 20 per second):** the probe said `CLOUD SITE` (the tunnel works, Kafka's door does not answer), which it had never said on a real site before. With the events 3000 made, Kafka had confirmed 208 and 2792 waited on the edge disk, the oldest for 190 seconds. `make health` said DEGRADED and named three things (the Kafka door, the open breaker, Kafka not ready). The alert `EdgeBacklogGrowing` fired and named runbook section 4. The breaker opened on the third failed batch and closed 0.42 seconds after Kafka answered again, after 23 failures in a row. After the restart the REST API said that all 3,000 events were stored and none was missing.
- **Result, MongoDB stopped (run `mdrill`, 9,000 events at 20 per second):** `make health` said DEGRADED with four findings and the pods `mongo 0/0, processor 0/1, restapi 0/2`. **`make alerts` said that no alert was pending or firing** while 6,366 events waited in Kafka: the processor's numbers were empty in Prometheus, so `CloudNotStoring` could not fire (mistake Y). Two of the four findings were worded wrongly (mistake Z). `make mongo-up` took 12.1 seconds, and after the processor had caught up the REST API said that all 9,000 events were stored and none was missing. **Run again after the fix (run `mdrill2`, 3,000 events):** `make alerts` showed the new alert `EventsWaitingInKafka` firing, with the pointer to runbook section 5; the number of events waiting in Kafka was 2,794 (the limit is 500); `make health` said DEGRADED with three findings, and the REST row said "no answer"; after `make mongo-up` no alert was pending or firing at the next look, about 74 seconds after the reading of the lag, and again about 100 seconds after that look; and the REST API said that all 3,000 events were stored, none missing, 33,005 documents in all (30,005 before the run, and 3,000 more).
- **Result, the monitoring stopped (run `mondrill`, 6,000 events at 20 per second):** with Prometheus, Grafana and Loki at zero pods, `make health` said DEGRADED with one finding (the monitoring is down: no alerts, no dashboards, no log search, and events still flow). The pods of the pipeline were ready (`kafka 1/1, mongo 1/1, processor 1/1, restapi 2/2`) and the stored number grew between its two readings (25,027, then 25,134). `make smoke` passed, in 53 seconds, and `make tunnel-status` said OK. **`make alerts` failed** with `error: timed out waiting for the condition`: it did not say that nothing was wrong. `make monitoring-up` took 32.5 seconds and loaded the four alert rules again (the new one among them); after it the REST API said that all 6,000 events were stored, none missing.
- **Risk that remains:** scaling a part to zero is a clean stop that keeps its disk, not a crash of the machine that holds the disk (the volumes are on one machine each; a lost machine was not tried). Each test ran once, on one network. The time that `make kafka-up` takes was not measured. No alert reaches a person (C6). The first MongoDB test found a gap in my alerts and two wrong sentences in `make health` (mistakes Y and Z); I fixed them and ran the test a second time, so MongoDB was stopped twice. The monitoring test lost Prometheus's history, which lives in the pod. Not measured: `make kafka-up`, `make kafka-down`, `make mongo-down`, `make monitoring-down`, how long `make alerts` waits before it fails with the monitoring down, and the moment when `EventsWaitingInKafka` started to fire (the first look was about two minutes after the stop).
- **Verified by Amshu:** I ran every command of the tests above on my own computer against my own cluster and saved the output of each as the files named. The counts come from the REST API, not from my reading of the logs.

The lines that prove it (Kafka stopped):

<!-- from: evidence/kafka-down-tunnel-status.txt -->
```text
  probe: CLOUD SITE: the tunnel works, but the Kafka door does not answer. Check the k3s server and the kafka pod (make status).
...
  producer: connected to Kafka = NO, events made 3000, confirmed by Kafka 208, waiting on disk 2792 (oldest 190 s)
  circuit breaker of the shipper: OPEN (3 or more failures in a row: only small trial batches are sent until Kafka confirms one)
```

📄 [View the full text file: kafka-down-tunnel-status.txt](evidence/kafka-down-tunnel-status.txt)

<!-- from: evidence/kafka-down-health.txt -->
```text
  Where it breaks (probe)      CLOUD SITE: the tunnel works, the Kafka door does not answer
  Producer, its own numbers    connected to Kafka: NO, 2792 events waiting on the edge disk, circuit breaker OPEN
...
VERDICT: DEGRADED - the pipeline still does its job and no event is lost, but not everything works:
...
  - Kafka is not ready: the edge keeps its events on disk and sends them when Kafka is back (make kafka-up if you stopped it)
```

📄 [View the full text file: kafka-down-health.txt](evidence/kafka-down-health.txt)

<!-- from: evidence/kafka-down-alerts.txt -->
```text
"alertname":"EdgeBacklogGrowing"
"action":"Runbook: runbook.md, section 4 (Kafka not accepting events). It clears by itself when Kafka accepts events again."
...
"state":"firing"
```

📄 [View the full text file: kafka-down-alerts.txt](evidence/kafka-down-alerts.txt)

<!-- from: evidence/kafka-down-breaker-log.txt -->
```text
{"ts":"2026-12-05T03:50:27.442+00:00","level":"warning","service":"producer","msg":"circuit breaker OPEN: 3 failures in a row. The pauses grow up to 15 seconds, and each attempt after a pause is a trial of only 10 events until Kafka confirms one. Nothing is dropped: the events stay on the disk.","failures":3,"retry_in":3.5,"trial":10}
...
{"ts":"2026-12-05T03:55:55.298+00:00","level":"info","service":"producer","msg":"connected to Kafka over TLS","broker":"kafka.ca4.internal:30092","topic":"network-flows"}
{"ts":"2026-12-05T03:55:55.722+00:00","level":"info","service":"producer","msg":"circuit breaker CLOSED: Kafka confirmed the trial of 10 events. The batches grow again (next 40), so the cloud site is not hit with a full batch the moment it comes back.","after_failures":23,"trial":10,"next_batch":40}
```

📄 [View the full text file: kafka-down-breaker-log.txt](evidence/kafka-down-breaker-log.txt)

<!-- from: evidence/kafka-down-rest-demo.txt -->
```text
  GET /runs/kdrill?expected=3000                     with login    -> 200  {"complete":true,"distinct_seq":3000,"expected":3000,"first_seq":1,"last_seq":3000,"missing_count":0,"missing_first":[],"run_id":"kdrill","stored":300...
```

📄 [View the full text file: kafka-down-rest-demo.txt](evidence/kafka-down-rest-demo.txt)

The lines that prove it (MongoDB stopped, first test):

<!-- from: evidence/mongo-down-health.txt -->
```text
  Pipeline pods (ready/all)    kafka 1/1, mongo 0/0, processor 0/1, restapi 0/2
...
VERDICT: DEGRADED - the pipeline still does its job and no event is lost, but not everything works:
...
  - MongoDB is not ready: nothing can be stored or read, Kafka keeps the events and the processor stores them when MongoDB is back (make mongo-up if you stopped it)
```

📄 [View the full text file: mongo-down-health.txt](evidence/mongo-down-health.txt)

<!-- from: evidence/mongo-down-alerts.txt -->
```text
No alert is pending or firing.
```

📄 [View the full text file: mongo-down-alerts.txt](evidence/mongo-down-alerts.txt)

<!-- from: evidence/mongo-down-queries.txt -->
```text
B, processor numbers that Prometheus has now (empty means none):
{"status":"success","data":{"resultType":"vector","result":[]}}
C, events waiting in Kafka for the processor:
{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1796444276.176,"6366"]}]}}
```

📄 [View the full text file: mongo-down-queries.txt](evidence/mongo-down-queries.txt)

<!-- from: evidence/mongo-down-rest-demo.txt -->
```text
  GET /runs/mdrill?expected=9000                     with login    -> 200  {"complete":true,"distinct_seq":9000,"expected":9000,"first_seq":1,"last_seq":9000,"missing_count":0,"missing_first":[],"run_id":"mdrill","stored":900...
```

📄 [View the full text file: mongo-down-rest-demo.txt](evidence/mongo-down-rest-demo.txt)

The lines that prove it (MongoDB stopped again, after the fix):

<!-- from: evidence/mongo-retest-alerts.txt -->
```text
"alertname":"EventsWaitingInKafka"
"action":"Runbook: runbook.md, section 5 (Events arrive but are not stored). Run: make diagnose"
...
"state":"firing"
```

📄 [View the full text file: mongo-retest-alerts.txt](evidence/mongo-retest-alerts.txt)

<!-- from: evidence/mongo-retest-lag.txt -->
```text
{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1796447409.502,"2794"]}]}}
```

📄 [View the full text file: mongo-retest-lag.txt](evidence/mongo-retest-lag.txt)

<!-- from: evidence/mongo-retest-health.txt -->
```text
  REST API through the tunnel  /health no answer, /ready no answer
...
  Pipeline pods (ready/all)    kafka 1/1, mongo 0/0, processor 0/1, restapi 0/2
...
VERDICT: DEGRADED - the pipeline still does its job and no event is lost, but not everything works:
  - the REST API does not answer through the tunnel: its pods are out of service while MongoDB is down, so the data cannot be read
```

📄 [View the full text file: mongo-retest-health.txt](evidence/mongo-retest-health.txt)

<!-- from: evidence/mongo-retest-alerts-after-up.txt -->
```text
Fri Dec  4 23:11:23 CST 2026
...
No alert is pending or firing.
```

📄 [View the full text file: mongo-retest-alerts-after-up.txt](evidence/mongo-retest-alerts-after-up.txt)

<!-- from: evidence/mongo-retest-rest-demo.txt -->
```text
  GET /runs/mdrill2?expected=3000                    with login    -> 200  {"complete":true,"distinct_seq":3000,"expected":3000,"first_seq":1,"last_seq":3000,"missing_count":0,"missing_first":[],"run_id":"mdrill2","stored":30...
```

📄 [View the full text file: mongo-retest-rest-demo.txt](evidence/mongo-retest-rest-demo.txt)

The lines that prove it (the monitoring stopped):

<!-- from: evidence/monitoring-down-health.txt -->
```text
  Stored flows, read twice     25027, then 25134 after 5 s (growing)
  Pipeline pods (ready/all)    kafka 1/1, mongo 1/1, processor 1/1, restapi 2/2
  Monitoring pods (ready/all)  prometheus 0/0, grafana 0/0, loki 0/0, alloy 3/3, kafka-exporter 1/1, mongodb-exporter 1/1
...
VERDICT: DEGRADED - the pipeline still does its job and no event is lost, but not everything works:
  - the monitoring is down or incomplete (prometheus 0/0, grafana 0/0, loki 0/0): no alerts, no dashboards, no log search, and make alerts fails. The pipeline does not use it, so events still flow (design section 11). Bring it back:  make monitoring-up
```

📄 [View the full text file: monitoring-down-health.txt](evidence/monitoring-down-health.txt)

<!-- from: evidence/monitoring-down-alerts.txt -->
```text
error: timed out waiting for the condition
```

📄 [View the full text file: monitoring-down-alerts.txt](evidence/monitoring-down-alerts.txt)

<!-- from: evidence/monitoring-down-smoke.txt -->
```text
RESULT: PASS - event smoke-1205-045050-723a went edge producer -> tunnel -> Kafka (partition 2, offset 8569) -> processor -> MongoDB -> REST API in 53 s
```

📄 [View the full text file: monitoring-down-smoke.txt](evidence/monitoring-down-smoke.txt)

<!-- from: evidence/monitoring-down-rest-demo.txt -->
```text
  GET /runs/mondrill?expected=6000                   with login    -> 200  {"complete":true,"distinct_seq":6000,"expected":6000,"first_seq":1,"last_seq":6000,"missing_count":0,"missing_first":[],"run_id":"mondrill","stored":6...
```

📄 [View the full text file: monitoring-down-rest-demo.txt](evidence/monitoring-down-rest-demo.txt)

<!-- from: evidence/prometheus-rules.txt -->
```text
"name":"CloudNotStoring"
"name":"EventsWaitingInKafka"
```

📄 [View the full text file: prometheus-rules.txt](evidence/prometheus-rules.txt)

### C14. When the tunnel is cut for ten minutes, the edge keeps every event on its disk, and after the restore the cloud site holds each event exactly once; the rule that drops a second copy ran on the real stack for the first time

- **Assumptions:** A3, A4 (a clean cut stands for an outage), A5, A6, A8 (the laptop stays awake and has disk room).
- **Evidence:** [drill-tunnel-drill-1205-052313.txt](evidence/drill-tunnel-drill-1205-052313.txt) (the report of the drill), [drill-tunnel-drill-1205-052313.json](evidence/drill-tunnel-drill-1205-052313.json) (the same run as numbers; twelve of its values are whole seconds, see the risk) and [drill-600-breaker-log.txt](evidence/drill-600-breaker-log.txt) (the producer's own log of those minutes). Third build. The date in the file names is the UTC date: the drill ran at 23:23 on the evening of 4 December, central time.
- **Validation:** `make drill-tunnel DRILL_ARGS="--outage 600"`. It is the drill of C5 with a cut of 600 seconds instead of 180: a new run of 13600 events at 20 per second, the tunnel cut after 20 seconds with `wg-quick down wg0`, brought back after the outage, a wait for the empty edge disk, and the exact count from the REST API (`GET /runs/<run>?expected=N`), with the same eleven checks. CA3's feedback had asked for a longer outage with exact preservation (AI log, row 15).
- **Result:** the tunnel was down 604 seconds. The producer lost its Kafka connection 11 seconds after the cut, and the probe said `TUNNEL`. The alert `EdgeSiteUnreachable` fired 23 seconds after the cut and cleared 5 seconds after the restore. Kafka had confirmed 427 events at the last look before the cut and confirmed nothing more until the restore (check 6 of the report). 12072 events were made during the outage, and 12063 of them waited on the edge disk when the tunnel came back, the oldest for 603 seconds. After the restore the handshake came back after 5 seconds and the Kafka connection after 21 seconds. The backlog then went quickly: Kafka had confirmed 637 events 21 seconds after the restore and 13364 at 43 seconds, when 3 events were left on the disk. The line "edge disk empty after 59 s" is later than that because the producer was still making the last events of the run. The cloud site holds 13600 of 13600 events, 0 missing and 0 unexpected.
- **The second copies:** the processor dropped 4 second copies in this run (the drill reads the processor's own counter, `processor_duplicates_total`, before and after). They are events that the producer sent again because a confirmation was lost, and the rule that keeps one document per `event_id` stored each of them once: the count above is exact. In the three drills of about three minutes the same line said 0, 0 and 0, so this is the first time that the rule ran on the real stack; before, only the unit tests had run it. I did not trace which events they were or why their confirmations were lost: the report says only that an event whose confirmation was lost is sent again.
- **The circuit breaker** (C11) opened on the third failure in a row, and after 38 failures in a row the first confirmed trial closed it, 2.19 seconds after the producer had reconnected (the last three lines below).
- **Risk that remains:** one kind of cut (a clean `wg-quick down`, not a lossy or half-open link), one length (604 seconds, a little more than ten minutes), one network, once. The edge disk held 12063 events, about 6 percent of the 200,000 that the spool holds (2 hours 47 minutes at 20 per second); a cut of hours, a full spool and what happens at the limit were not run (A8). The four second copies show that the rule works when it is needed; they do not show how it behaves with many more. The data file of this run was damaged by the scrub of that evening and I repaired it by hand: the `.json` holds twelve times in whole seconds (seven values of `t` and five of `oldest`) where the run had fractions, and the text report next to it is as the drill printed it (mistake AA). The log of the producer was taken with `docker logs` and keeps only the lines about unconfirmed batches, connections and the breaker, each cut at 400 characters.
- **Verified by Amshu:** I ran the command on the third build, watched it end with `RESULT: PASS`, and saved the report and the data file; I took the producer's log of the same minutes and saved it ([drill-600-breaker-log.txt](evidence/drill-600-breaker-log.txt)).

The lines that prove it:

<!-- from: evidence/drill-tunnel-drill-1205-052313.txt -->
```text
  restored   +  21 s   tunnel up     Kafka connected yes   events made 12880   confirmed   637   on disk 12243 (oldest 622 s)
...
  restored   +  43 s   tunnel up     Kafka connected yes   events made 13367   confirmed 13364   on disk     3 (oldest 0 s)
...
  the tunnel was down for     604 seconds
  alert EdgeSiteUnreachable  fired 23 s after the cut, and cleared 5 s after the restore
...
  events made meanwhile       12072  (all kept on the edge disk; at the end of the outage 12063 waited there, the oldest for 603 s)
  after the restore           handshake after 5 s, Kafka connection after 21 s, edge disk empty after 59 s
...
  second copies dropped       4  (at-least-once sending: an event whose confirmation was lost is sent again, and stored once)
  the cloud site holds        13600 of 13600 events, 0 missing
...
  ok        Kafka confirmed nothing while the tunnel was down   (0 events were confirmed between 15 s after the cut and the restore)
...
  ok        The cloud site holds every event, exactly once   (stored 13600 of 13600, missing 0)
  ok        A second copy of an event was recognised and dropped, never stored twice   (the processor dropped 4 second copies (events sent again because a confirmation was lost))
...
RESULT: PASS - the tunnel was down for 604 seconds, the edge kept every event on its disk, and after the restore the cloud site holds all 13600 events exactly once
```

📄 [View the full text file: drill-tunnel-drill-1205-052313.txt](evidence/drill-tunnel-drill-1205-052313.txt)

<!-- from: evidence/drill-600-breaker-log.txt -->
```text
{"ts":"2026-12-05T05:24:06.514+00:00","level":"warning","service":"producer","msg":"circuit breaker OPEN: 3 failures in a row. The pauses grow up to 15 seconds, and each attempt after a pause is a trial of only 10 events until Kafka confirms one. Nothing is dropped: the events stay on the disk.","failures":3,"retry_in":3.7,"trial":10}
...
{"ts":"2026-12-05T05:34:05.402+00:00","level":"info","service":"producer","msg":"connected to Kafka over TLS","broker":"kafka.ca4.internal:30092","topic":"network-flows"}
{"ts":"2026-12-05T05:34:07.593+00:00","level":"info","service":"producer","msg":"circuit breaker CLOSED: Kafka confirmed the trial of 10 events. The batches grow again (next 40), so the cloud site is not hit with a full batch the moment it comes back.","after_failures":38,"trial":10,"next_batch":40}
```

📄 [View the full text file: drill-600-breaker-log.txt](evidence/drill-600-breaker-log.txt)

### C15. The disks, the Kubernetes Secrets and the laptop's disk were checked for encryption at rest, and the traffic that the tunnel carries was measured

- **Assumptions:** A1, A6.
- **Evidence:** [disks-encrypted.txt](evidence/disks-encrypted.txt), [k3s-secrets-encryption.txt](evidence/k3s-secrets-encryption.txt), [filevault.txt](evidence/filevault.txt) and [egress.txt](evidence/egress.txt), all from the third build.
- **Validation:** for the disks I asked AWS for the `Encrypted` flag of every volume that carries the project tag; for the Secrets I asked k3s on the server machine for the status of its secrets encryption; for the laptop I asked macOS whether FileVault is on; and `make egress` reads WireGuard's own counters in the tunnel container, one number for each direction. The professor's point (3 December) was that traffic out of AWS is what costs money and that a Kafka broker on each side of the boundary would copy data across it for as long as both run; the design has one Kafka, in the cloud.
- **Result:** the four volumes (three cluster machines and the gateway) are encrypted. k3s reports `Encryption Status: Enabled`, with `All hashes match`, and an AES-CBC key. FileVault is on. Since the tunnel was last brought up, 1.8 MiB came from the cloud site to the laptop (the direction that AWS bills) and 4.9 MiB went from the laptop to the cloud site (free); the billed direction was 27 percent of the traffic, which at the example price of $0.09 per GB, with none of the free allowance left, would be $0.000168. The counters are those of the hours since the tunnel was brought up, with a few runs, not of a month.
- **Risk that remains:** AWS holds the key of the disks (the account's default key), so the encryption protects a disk that is taken out of AWS, not one that is read through AWS. The events are plain documents in MongoDB, on an encrypted disk; Prometheus and Loki are not encrypted inside the cluster; nothing is encrypted in use; the spool on the laptop is a plain SQLite file in a Docker volume, which Docker Desktop keeps inside a disk image on the Mac, and FileVault protects that when the Mac is off or locked, not while I am logged in ([design.md](design.md), section 7). The price is the example on AWS's pricing page; I read no bill. The egress numbers say nothing about a longer run.
- **Verified by Amshu:** I ran the four commands on my own computer and my own AWS account, on the third build, and saved the output of each file above.

The lines that prove it:

<!-- from: evidence/disks-encrypted.txt -->
```text
True	True	True	True
```

📄 [View the full text file: disks-encrypted.txt](evidence/disks-encrypted.txt)

<!-- from: evidence/k3s-secrets-encryption.txt -->
```text
Encryption Status: Enabled
...
Server Encryption Hashes: All hashes match
...
 *      AES-CBC   aescbckey
```

📄 [View the full text file: k3s-secrets-encryption.txt](evidence/k3s-secrets-encryption.txt)

<!-- from: evidence/filevault.txt -->
```text
FileVault is On.
```

📄 [View the full text file: filevault.txt](evidence/filevault.txt)

<!-- from: evidence/egress.txt -->
```text
  cloud site -> laptop     1.8 MiB   data OUT of AWS to the internet: the direction AWS bills (the REST answers and the acknowledgements)
  laptop -> cloud site     4.9 MiB   data INTO AWS: free (the events themselves, and what Prometheus reads from the producer)
  cloud to laptop (the cloud's data out, billed) 1.8 MiB, laptop to cloud (free) 4.9 MiB; the billed direction is 27 percent of the traffic, about $0.000168 at $0.09 per GB if none of the free allowance were left
```

📄 [View the full text file: egress.txt](evidence/egress.txt)

### C16. The processor's autoscaler added a pod above 70 percent CPU and took it away again, by itself, four times in about seven and a half hours

- **Assumptions:** A6.
- **Evidence:** [hpa-events.txt](evidence/hpa-events.txt), the output of `kubectl describe hpa processor` after the third build's drill.
- **Validation:** the Kubernetes autoscaler `processor` (1 to 3 pods, 70 percent CPU, added one pod per 30 seconds at most, removal after a 60-second window; the manifest is CA3's) reads the metrics server, not Prometheus, so it works when the monitoring is down (design.md, sections 10 and 11). I did not run a test for it in CA4; Kubernetes keeps its events, and I asked for them.
- **Result:** the events say that the autoscaler set the size to 2 four times (`cpu resource utilization (percentage of request) above target`) and back to 1 four times (`All metrics below target`) in the seven and a half hours since the cluster was built, the latest scale-up a few minutes before the capture, which is when the drill's backlog was being stored.
- **Risk that remains:** these are events of ordinary runs, not a planned load test: I do not know what load made each one, and the events show a size of 2, never 3. The processor has three partitions to read, so three pods is the most that helps. Kubernetes keeps events for about an hour, so the older ones were not there to read; the "(x4 over 7h33m)" counts them.
- **Verified by Amshu:** I ran the command on my own computer after the drill and saved its output.

The lines that prove it:

<!-- from: evidence/hpa-events.txt -->
```text
Min replicas:                                          1
Max replicas:                                          3
...
  Normal  SuccessfulRescale  3m54s (x4 over 7h33m)  horizontal-pod-autoscaler  New size: 2; reason: cpu resource utilization (percentage of request) above target
  Normal  SuccessfulRescale  2m39s (x4 over 7h31m)  horizontal-pod-autoscaler  New size: 1; reason: All metrics below target
```

📄 [View the full text file: hpa-events.txt](evidence/hpa-events.txt)

### C17. With the gateway machine stopped on purpose, the edge kept its events and the probe said GATEWAY OR INTERNET; after the machine was started again the tunnel came back by itself, and the cloud site held every event of the run

- **Assumptions:** A4 (a stopped machine stands for a lost gateway), A6, A15 (a stopped gateway comes back with its address and its tunnel).
- **Evidence:** [gateway-test-times.txt](evidence/gateway-test-times.txt) (the time when AWS accepted the stop and the start), [gateway-down-health.txt](evidence/gateway-down-health.txt), [gateway-down-tunnel-status.txt](evidence/gateway-down-tunnel-status.txt) and [gateway-down-alerts.txt](evidence/gateway-down-alerts.txt) (about two minutes after the stop), [gateway-down-breaker-log.txt](evidence/gateway-down-breaker-log.txt) (the producer's log from the stop to the restart), [gateway-up-health.txt](evidence/gateway-up-health.txt) and [gateway-up-tunnel-status.txt](evidence/gateway-up-tunnel-status.txt) (about two minutes after the start) and [gateway-down-rest-demo.txt](evidence/gateway-down-rest-demo.txt) (the exact count of the run when it had ended; "down" is in its name because it belongs to this test, and it was run after everything was back). Third build, the evening of 4 December, central time; the files that carry a UTC time show 5 December.
- **Validation:** during a run of 9,000 events at 20 per second (run `gwdrill`) I stopped the gateway machine with `aws ec2 stop-instances` (the instance is found by its tags `Project=CS5287-CA4` and `Role=gateway`), looked with `make health`, `make tunnel-status` and `make alerts` about two minutes later, started the machine with `aws ec2 start-instances`, did nothing else on the laptop or in the cloud, looked again with `make health` and `make tunnel-status` about two minutes after the start, and asked the REST API for the exact count when the run had ended (`make rest-demo`, `expected=9000`). The start command is in [runbook.md](runbook.md), section 3, step 5; the stop finds the machine the same way. The producer's log of those minutes was taken with `docker logs`, as in C14. On 12 November the professor asked what the system does when a part fails; the gateway is the one machine that every event passes, and the runbook had marked its row "designed, not run".
- **Result, with the machine stopped:** AWS accepted the stop at 2026-12-05 05:54:07 UTC. The producer's own log shows the circuit breaker opening on the third failure at 05:54:29 UTC, 22 seconds after that. About two minutes after the stop `make health` said DEGRADED with two findings: the gateway does not answer at all (my internet, my address or the gateway machine), with 2600 events waiting on the edge disk, the oldest for 129 seconds and none lost; and the circuit breaker of the shipper is open. The probe said `GATEWAY OR INTERNET`: the gateway through the tunnel, Kafka's door through the tunnel and the gateway outside the tunnel all gave no answer (`make tunnel-status`). The REST row said "not asked (the way to the cloud is not open)". The pods of the cloud site were all ready (`kafka 1/1, mongo 1/1, processor 1/1, restapi 2/2`): the cloud site was fine, the way to it was gone. `make alerts` showed `EdgeSiteUnreachable` firing, with the pointer to runbook section 3.
- **Result, after the start:** AWS accepted the start at 2026-12-05 05:57:04 UTC, so the machine had been stopped for 2 minutes 57 seconds. Nothing else was done. 19 seconds later, at 05:57:23 UTC, the producer was connected to Kafka again, and the circuit breaker closed 0.36 seconds after that, after 14 failures in a row (the last three lines of the log below; the 19 seconds include the machine's start). About two minutes after the start `make health` said OPERATING: the probe said `OK`, the producer was connected to Kafka with 3 events waiting and the breaker closed, the REST API answered, and the number of stored flows was growing. `make tunnel-status` said that 6894 events had been made and 6892 confirmed. When the run had ended the REST API said that all 9000 events were stored and 0 were missing.
- **Risk that remains:** one stop, of 2 minutes 57 seconds, of a machine that AWS shut down in an orderly way, not a crash. A gateway that is lost (the machine gone, with its keys) and a stop that lasts hours (the spool holds 2 hours 47 minutes, A8) were not tried. My first look came about two minutes after the stop, so I did not see how long the alert needs to fire. The probe's verdict `GATEWAY OR INTERNET` has three causes (the gateway, my internet, my address) that it cannot tell apart, and I tried only the first. The tunnel came back by itself because the machine keeps its Elastic IP across a stop (AWS says that an Elastic IP stays with the instance while a public address that AWS assigns by itself is lost: [How EC2 instance stop and start works](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/how-ec2-instance-stop-start-works.html)) and starts WireGuard at boot (`wg-quick@wg0`, set by the Ansible role); I did not test a gateway without an Elastic IP.
- **Verified by Amshu:** I ran the stop, the start, the looks and the count myself, on the third build, in my Terminal, and saved the output of each look as the files named; I did nothing else between the start and the second look.

The lines that prove it:

<!-- from: evidence/gateway-test-times.txt -->
```text
gateway: stop accepted at 2026-12-05 05:54:07 UTC
gateway: start accepted at 2026-12-05 05:57:04 UTC
```

📄 [View the full text file: gateway-test-times.txt](evidence/gateway-test-times.txt)

<!-- from: evidence/gateway-down-health.txt -->
```text
  Tunnel handshake             122 seconds ago
  Where it breaks (probe)      GATEWAY OR INTERNET: the gateway does not answer even outside the tunnel
  Producer, its own numbers    connected to Kafka: NO, 2600 events waiting on the edge disk, circuit breaker OPEN
  REST API through the tunnel  not asked (the way to the cloud is not open)
...
VERDICT: DEGRADED - the pipeline still does its job and no event is lost, but not everything works:
  - the gateway does not answer at all (your internet, your address, or the gateway machine): 2600 events wait on the edge disk, the oldest for 129 s, and none is lost
```

📄 [View the full text file: gateway-down-health.txt](evidence/gateway-down-health.txt)

<!-- from: evidence/gateway-down-tunnel-status.txt -->
```text
  probe: GATEWAY OR INTERNET: the gateway machine does not answer even outside the tunnel. Check your internet connection, and that your public address did not change (make cluster-up updates the firewall).
         gateway through the tunnel: no answer,  Kafka door through the tunnel: no answer,  gateway outside the tunnel: no answer
  producer: connected to Kafka = NO, events made 3591, confirmed by Kafka 779, waiting on disk 2801 (oldest 140 s)
  circuit breaker of the shipper: OPEN (3 or more failures in a row: only small trial batches are sent until Kafka confirms one)
```

📄 [View the full text file: gateway-down-tunnel-status.txt](evidence/gateway-down-tunnel-status.txt)

<!-- from: evidence/gateway-down-alerts.txt -->
```text
"alertname":"EdgeSiteUnreachable"
"action":"Runbook: runbook.md, section 3 (Tunnel down). The edge keeps its events on disk, nothing is lost. Run: make tunnel-status"
...
"state":"firing"
```

📄 [View the full text file: gateway-down-alerts.txt](evidence/gateway-down-alerts.txt)

<!-- from: evidence/gateway-down-breaker-log.txt -->
```text
{"ts":"2026-12-05T05:54:29.351+00:00","level":"warning","service":"producer","msg":"circuit breaker OPEN: 3 failures in a row. The pauses grow up to 15 seconds, and each attempt after a pause is a trial of only 10 events until Kafka confirms one. Nothing is dropped: the events stay on the disk.","failures":3,"retry_in":2.2,"trial":10}
...
{"ts":"2026-12-05T05:57:23.270+00:00","level":"info","service":"producer","msg":"connected to Kafka over TLS","broker":"kafka.ca4.internal:30092","topic":"network-flows"}
{"ts":"2026-12-05T05:57:23.625+00:00","level":"info","service":"producer","msg":"circuit breaker CLOSED: Kafka confirmed the trial of 10 events. The batches grow again (next 40), so the cloud site is not hit with a full batch the moment it comes back.","after_failures":14,"trial":10,"next_batch":40}
```

📄 [View the full text file: gateway-down-breaker-log.txt](evidence/gateway-down-breaker-log.txt)

<!-- from: evidence/gateway-up-health.txt -->
```text
  Where it breaks (probe)      OK: the tunnel carries traffic and the Kafka door of the cloud site answers
  Producer, its own numbers    connected to Kafka: yes, 3 events waiting on the edge disk, circuit breaker closed
...
  Stored flows, read twice     53373, then 53469 after 5 s (growing)
...
VERDICT: OPERATING - every signal is fine.
```

📄 [View the full text file: gateway-up-health.txt](evidence/gateway-up-health.txt)

<!-- from: evidence/gateway-up-tunnel-status.txt -->
```text
  producer: connected to Kafka = yes, events made 6894, confirmed by Kafka 6892, waiting on disk 5 (oldest 0 s)
```

📄 [View the full text file: gateway-up-tunnel-status.txt](evidence/gateway-up-tunnel-status.txt)

<!-- from: evidence/gateway-down-rest-demo.txt -->
```text
  GET /runs/gwdrill?expected=9000                    with login    -> 200  {"complete":true,"distinct_seq":9000,"expected":9000,"first_seq":1,"last_seq":9000,"missing_count":0,"missing_first":[],"run_id":"gwdrill","stored":90...
```

📄 [View the full text file: gateway-down-rest-demo.txt](evidence/gateway-down-rest-demo.txt)
## Assumptions

Each assumption is written so that it can be tested. The last column says what happened.

| # | Assumption | Why it matters | How it was tested | What happened |
|---|---|---|---|---|
| A1 | I work as a dedicated IAM user (not root) who may create and delete the EC2, VPC and Elastic IP resources of this project in `us-east-2` and list resources by tag, and my account allows at least 8 vCPUs of the `T` instance family (three `t3.medium` and one `t3.micro` need 8). | Without these rights or this quota the first apply fails, and the scan cannot look. | `make cluster-up` created 28 resources on all three builds, and the scan's tag check ran after every destroy. | Held. |
| A2 | My public internet address can change while the sites exist. | The firewall lets SSH (the Kubernetes API reaches me through an SSH forward), Ansible and the tunnel's UDP port in from one address, the one that Terraform looked up at the last `make cluster-up`. A new address blocks all of them. | It changed on 1 December (a new network). The second `make cluster-up` updated three firewall rules in place and everything worked again ([first-site/redeploy-changed.txt](evidence/first-site/redeploy-changed.txt)). [runbook.md](runbook.md), sections 2 and 3, say what to do. | Held. The AI's first advice was wrong (mistake A). |
| A3 | Docker Desktop on my Mac (Apple M3) has the WireGuard kernel module and lets a container with `NET_ADMIN` use it, and the producer can share that container's network and hosts file. | The whole edge site rests on it. Without the module the container falls back to `wireguard-go`, which I never ran. | On the second build `docker logs ca4-edge-wg` printed `tunnel: wg0 is up (kernel)` (seen in my Terminal, not saved). On the third build the line was saved ([wireguard-mode.txt](evidence/wireguard-mode.txt)). The tunnel and the hosts file work on all three builds (C1, C4). | Held on Docker Desktop for Mac. Linux, Windows and the `wireguard-go` fallback were not tried. |
| A4 | A clean cut (`wg-quick down wg0`) stands for a real outage of the tunnel. | Real outages are messier: a lossy link, a router that forgets its mapping, a path that works in one direction only. | Not tested in any other way. The nearest test is the gateway machine stopped (C17), where the far end of the tunnel disappeared, not the near end. The other failures that I caused (Kafka, MongoDB and the monitoring stopped, C13) were in the cloud site, not in the tunnel. | Open. Read the drills as "what happens when the tunnel disappears cleanly" (C5, C14). |
| A5 | The 5,000-row sample, replayed in a loop, is enough to show that the pipeline is correct and what a cut does, not how it behaves on real traffic. | The full dataset is much larger. | Every event has its own id (run id plus sequence number), so 5,200 events are 5,200 different events even though only 5,000 different rows exist. Not tested at full size. | Open (README, section 8). |
| A6 | Everything ran once per build, on one home network, on one Mac, in one AWS region, by one person. | It is the limit of every claim below. | The packet says so in each claim. There are three builds: 1 December, 2 December (from a clean clone) and 4 December. | Held as a limit, not as a test. |
| A7 | A node port with `externalTrafficPolicy: Local` keeps the caller's address on k3s, so that a NetworkPolicy can name the tunnel range for Kafka's door. | Kubernetes does not define whether an address is rewritten before or after a policy applies ([Network Policies](https://kubernetes.io/docs/concepts/services-networking/network-policies)). If the address were rewritten, the policy would block the edge or would have to be opened wider. | The edge reached Kafka's door through the node port with the policy in place (C3). The opposite, a wrong source being refused, was not tried. | Held for the right source. Open for a wrong one. |
| A8 | The laptop stays awake and Docker Desktop has free disk for the spool during a drill. A full spool (200,000 events) needs about 870 MB, projected from 20,000 events that took 87 MB in the sandbox. | A sleeping laptop looks like a cut tunnel, and a full disk stops the producer. | The three drills held at most 3687 events on the disk, and the cut of ten minutes (C14) held 12063, about 6 percent of what the spool holds. A full spool was not tried for real. | Held for the drills. |
| A9 | The three application images are public on `ghcr.io`, for amd64 and arm64, so that the nodes pull them with no login. | A first publish there is private by default ([container registry](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)); a private image needs a pull secret, and there is none. | I made the three packages public by hand. The pods started on all three builds, and no pull secret exists in the manifests. | Held. |
| A10 | Terraform's local state file is the only record of what Terraform made, and it belongs to the folder that deployed. | Without it `terraform destroy` cannot find the resources. | I destroyed each build from the folder that built it. `make scan` asks AWS directly and does not use the state (C8). | Held. Losing the folder would mean cleaning up by hand, guided by the scan. |
| A11 | A reviewer has `make`, `python3` with PyYAML and the packages of `tests/requirements.txt` (and, to build the sites, Terraform, Ansible, `kubectl`, Docker Desktop and AWS credentials). | `make verify` and `make test` need no cluster, but they need these. | GitHub runs both at every push on Python 3.11 (Linux), and I ran both on my Mac with my own Python. | Held on macOS and on GitHub's Linux. Windows was not tried. |
| A12 | The numbers of the circuit breaker (it opens after three failures in a row, a trial is 10 events, a batch grows by a factor of four) are a sensible setting for this system. | Too few failures would open it on one lost packet; too many would keep sending full batches into a failed service. | They are my choice and were not tuned. The breaker opened on the third failure and closed after the first confirmed trial in a practice cut, in the drill, in the Kafka test, in the cut of ten minutes and in the gateway test (C11, C13, C14, C17). | Held for the cuts that I made. Open for a link that flaps. |
| A13 | Six signals that do not come from the monitoring (the containers, the WireGuard handshake, the probe, the producer's own numbers, the REST API and the pods) are enough to name the state of the system. | If they were wrong together, `make health` would give a wrong verdict with confidence. | The verdict was OPERATING when idle and when events flowed, DEGRADED for a cut tunnel and for a stopped Kafka, MongoDB, monitoring and gateway machine, and each time it named the broken part (C12, C13, C17). The verdict STOPPED was never seen on the real system. | Held for the failures that I caused. Open for failures that fool all six at once. |
| A14 | Scaling a part to zero pods (`make kafka-down`, `make mongo-down`, `make monitoring-down`) stands for that part failing, and the part comes back with the data it stored. | A real failure is a crash, or a lost machine and its disk. | The disks of Kafka and MongoDB are kept (`whenScaled: Retain`), and after each restart the REST API counted the run exactly (C13). | Held for a clean stop. Open for a crash, and for the loss of the machine that holds a disk. |
| A15 | A gateway machine that is stopped and started again comes back with the same public address and its tunnel up by itself, so that the laptop needs no change. | The laptop cannot be changed while the way to the cloud is gone. The gateway has an Elastic IP, which stays with the machine across a stop, and the Ansible role starts WireGuard at boot (`wg-quick@wg0`), see [How EC2 instance stop and start works](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/how-ec2-instance-stop-start-works.html) and [runbook.md](runbook.md), section 3, step 5. | I stopped the gateway machine with `aws ec2 stop-instances` for 2 minutes 57 seconds during a run, started it with `aws ec2 start-instances`, and did nothing else (C17). | Held for one stop of three minutes. Open for a stop of hours, for a gateway that is lost (not stopped), and for a gateway without an Elastic IP. |
## Failures found and fixed

A packet that shows only success is not evidence. These are the failures that mattered most. The AI log ([ai-guidance-log.md](ai-guidance-log.md), second table) holds 30 mistakes, with the way each was found. Each row follows the same path: what I expected, what the test or my reading showed, the correction, the evidence, and what is left.

| Mistake | What I expected, and what the test showed | The correction | Evidence, and what is left |
|---|---|---|---|
| A | After my internet address changed, the tunnel and SSH would work again once a file was committed (Claude's first advice). They did not: that file was already tracked, and the real cause was that the firewall follows the address that Terraform looked up at the last apply. | A second `make cluster-up` updated the three firewall rules in place. Claude withdrew its advice, and the runbook says what to do when the address changes. | [first-site/redeploy-changed.txt](evidence/first-site/redeploy-changed.txt) (`will be updated in-place` three times). Left: a changed address still blocks everything until `make cluster-up` runs; nothing detects it. |
| B | Claude's time estimates would be right. They were too high every time: `make up` 3 minutes against 10, the edge image build 12 seconds against 3 to 6 minutes, the drill about 4 minutes 45 seconds against 5 to 6, and `make deploy` 4 minutes 58 seconds against 15 (the README and the Makefile said about 20). | The README and the Makefile now say "about 5 minutes" for the deploy, the measured time; the third build took 4 minutes 10 seconds. | The times are in my Terminal, not in a saved file. Left: every other estimate is marked as an estimate or was removed. |
| C | A second `make cluster-up` would change nothing. On the first build Ansible showed `changed=1` on the gateway every time: a task of the gateway role made the folder for the edge files on my computer with mode 0755, while `make edge-keys` (the first step of `make cluster-up`) makes it 0700, so each run changed it back. | The role's mode was set to 0700 (commit `2bf6112`). | [first-site/redeploy-changed.txt](evidence/first-site/redeploy-changed.txt) (`changed=1`) against [second-site/redeploy-noop.txt](evidence/second-site/redeploy-noop.txt) (`changed=0` on all four machines). Left: no test covers it; the second build's run is the proof. |
| D | The drill's report would say exactly what happened. Reading the first report showed three faults: the 11th check read as if a second copy had been dropped when none had arrived; the line `events made meanwhile` counted 52 events that Kafka had confirmed just before the cut took effect (3,705 against 3,653 that waited on the disk); and check 5 could say FAIL on a slow cut although nothing was lost. | The drill's wording and counts were corrected, and tests that fail on the old code were added (`tests/test_drill.py`). | [first-site/drill-tunnel-drill-1202-031453.txt](evidence/first-site/drill-tunnel-drill-1202-031453.txt) (the old wording) against [drill-tunnel-drill-1202-170030.txt](evidence/second-site/drill-tunnel-drill-1202-170030.txt) (the new). Left: the first build's file keeps the old wording, and the packet says which number counts. |
| E | `make verify` would pass on my Mac because it passed in the sandbox and on GitHub. It failed 1 of 53 on my Mac: the check that no cloud address is written outside the plan read Terraform's state backup, a file that exists only where Terraform ran. Claude's message had said PASS. | The check skips Terraform's state files and the generated inventory; `make verify` passed on my Mac and the commit followed. | My Terminal showed `RESULT: FAIL - 1 of 53 checks failed`; no file was saved. [verify.txt](evidence/verify.txt) is a passing run on my Mac after the fix. Left: a pass elsewhere is not proof of a pass here. |
| G | Every `make` command that a program prints is a real target. Two were not: `make logs-trace` at the end of the smoke test and `make netpol-check` in an error message, both left over from CA3. | Both were removed, and `tests/test_make_hints.py` fails if a program names a target that the Makefile lacks. | [first-site/smoke.txt](evidence/first-site/smoke.txt) still shows the dead hint, because the first build ran the old code. Left: two comments in `policies/networkpolicies.yaml` still mention `make netpol-check`; I left them because changing the annotation would change a live object. |
| H | The documents said what was true. After the second build they still said "not yet deployed", "never run" and "about 20 minutes". Found in my readiness check before the video. | The README, the runbook and the design page were corrected, with what ran and what did not. | No file shows it: `make verify` cannot see a sentence that was true before a deployment. Left: such a sentence can come back; only a reading finds it. |
| I | The operator could read the alert. No document showed how: the REST API's `/alerts` lists the flows that the pipeline treats as alerts (from CA3), not Prometheus's alerts. | `make alerts` prints what Prometheus has pending or firing, and the runbook's section 3 starts with it. | See C6. Left: `make alerts` was first run for real in the step that added it. |
| K | The evidence would be scrubbed before it is committed. Claude's plan had no scrub step, and `make verify` skipped `evidence/` (found before any evidence was committed). The first scrub also missed `sgr-` ids and the last four digits of the account number, and printed absolute paths of my home folder. | `make scrub`, a section of `make verify`, and `tests/test_scrub.py` were added. | The check line in [verify.txt](evidence/verify.txt) (C10). Left: the scrub knows patterns, not secrets. |
| P | Claude's notes said that the second site was still running and its next steps were written for it, but I had destroyed it on 2 December. My Terminal history, pasted on 4 December, showed the destroy. | Claude read the history before it wrote the next step, and its notes were corrected. | [second-site/destroy-scan.txt](evidence/second-site/destroy-scan.txt) (the scan of that destroy ended `CLEAN`). Left: Claude knows only what I paste; `make scan` is the check that asks AWS what exists. |
| U | Claude told me in a status message that `make health` would wait about 25 seconds for the REST API during a cut. The code already skipped that question when the probe is not `ok`, and in my practice cut the report came back in 7.4 seconds. | Claude read the code after sending the message and corrected it in the next one. | [health-degraded.txt](evidence/health-degraded.txt) is the report of that cut; the time is in my Terminal, not in a saved file. Left: this is the habit behind B, E, G and H, a sentence about what a command does before it ran. My rule: a prediction counts only after a file or my Terminal shows it. |
| W | A check and the action that it guards would stay together. Claude's check before the commit of the evidence counted `"complete": true` with a space, but the REST API writes `"complete":true`, so it printed 0. The chain stopped there, but the next block, `git add` and `git push`, was separate and I ran it: the evidence reached GitHub (`150dc47..9d79a20`) before `make scrub` and `make verify` had passed in that chain. | Claude ran `make verify` (55 checks) and the tests (213) on the pushed files, and both passed; I ran the step again with a pattern that allows the optional space, and the scrub changed nothing. Since then the check and the action it guards are one command chain, and a pattern is tried on the real file first. | The same scrub and verify runs are in the later runs of C10 ([verify.txt](evidence/verify.txt)). Left: a chain can still be cut by running the next block by hand; the habit is the fix, not the tool. |
| Y | The alert for a MongoDB stop would fire. The `make mongo-down` message that Claude wrote named `CloudNotStoring`, but that alert cannot fire in this failure: the processor is not ready, Prometheus then has no processor numbers, and the comparison has nothing to compare. Claude predicted this from the manifests; my test confirmed it: `make alerts` printed "No alert is pending or firing." while 6,366 events waited in Kafka. | A new alert, `EventsWaitingInKafka`, reads Kafka's own lag (more than 500 events waiting for a minute); the message, the runbook, the README and the design page name it. In the second test the new alert fired with 2,794 events waiting ([mongo-retest-alerts.txt](evidence/mongo-retest-alerts.txt), [mongo-retest-lag.txt](evidence/mongo-retest-lag.txt)) and no alert was pending or firing after `make mongo-up` ([mongo-retest-alerts-after-up.txt](evidence/mongo-retest-alerts-after-up.txt)). | [mongo-down-alerts.txt](evidence/mongo-down-alerts.txt) and [mongo-down-queries.txt](evidence/mongo-down-queries.txt) are the "before". Left: `CloudNotStoring` stays for a processor that runs and stores nothing; it has never fired. No alert reaches a person (C6). |
| Z | The report of `make health` would describe the MongoDB stop correctly. It said "storing events is not affected" about the silent REST API, which is wrong when the database is down (Claude predicted this from the code), and its REST row said "not asked (the way to the cloud is not open)" for a REST API that had been asked and had not answered (only my paste showed this). | The finding says that the REST API's pods are out of service while MongoDB is down, so the data cannot be read; the row says "not asked" only when the way to the cloud is closed, and "no answer" otherwise; two tests were added. In the second test `make health` named three findings with the new wording, and its REST row said "no answer" ([mongo-retest-health.txt](evidence/mongo-retest-health.txt)). | [mongo-down-health.txt](evidence/mongo-down-health.txt) is the report with the old wording. Left: the other findings were right in that test, and the verdict STOPPED was never seen on the real system. |
| AA | The scrub would change only what it should. Its rule for a 12-digit number (an AWS account number looks like one) also took the twelve digits after a decimal point: the data file of the ten-minute drill had twelve times with exactly twelve digits in their fraction, and the scrub wrote `"t": 21.<12-digit-number>,` and eleven more like it. The file was no longer valid JSON. The chain that I ran (`make scrub`, `make verify`, `git add`, `git commit`) went on, because the scrub reports a change and does not fail, and the commit `c574456` holds the broken file. | The rule now skips twelve digits that follow a decimal point, with new tests in `tests/test_scrub.py`, and I repaired the file by replacing each broken number with its whole seconds. | My Terminal showed `changed (12 12-digit numbers)` for a file that holds no account number. [drill-tunnel-drill-1205-052313.json](evidence/drill-tunnel-drill-1205-052313.json) is the repaired file: seven values of `t` and five of `oldest` are whole seconds and their fractions are lost; the text report of the same run was not touched by the scrub. Left: the scrub is a set of patterns and one of them cost data once; a line that says `changed` for a file that should hold nothing private now needs a look before the commit. |

Three smaller ones, found in my final patch before I applied it, are in the AI log (AB to AD): four wrong sentences in the documents that Claude checked against the saved files, a README path without the folder `evidence/` that `make verify` refused, and a stray line in a new test file.
## Escalation path

This system does not repair itself in every case, and I do not want it to look as if it did. These are the places where a person stays in the loop, on purpose or because nothing else is built:

- **A `make deploy` or `make cluster-up` that stops half-way** is not rolled back or retried. Terraform's state shows what was made, and running the command again continues from there; I did not interrupt an apply to try it (on the first build I interrupted `terraform init` once, and running it again worked). `make scan` shows what AWS holds in the meantime.
- **A pod that does not become ready** stops `make up` with an error after its wait. Kubernetes restarts a crashed container by itself, but nothing decides to try something else. `make diagnose` only reads: it prints the nodes, the pods that are not ready, their events and logs, and no Secret. A person decides what to do next.
- **A broken tunnel stays broken until a person acts.** WireGuard's keep-alive finds a returning tunnel again by itself, but nothing brings a cut tunnel back. The alert says that the edge cannot be reached, `make health` and `make tunnel-status` say where the break is, and `make tunnel-up` or the steps of the runbook's section 3 bring it back (C6, C12). Nothing sends the alert to anyone.
- **A stopped gateway machine comes back only when a person starts it.** Nothing starts it; the runbook's section 3, step 5 has the command. In the test it was started 2 minutes 57 seconds after the stop, and the tunnel came back by itself (C17). A gateway that is lost, not stopped, was not tried.
- **A changed internet address** of mine blocks SSH, the `kubectl` forward and the tunnel until a person runs `make cluster-up`, which moves the firewall to the new address (A2). Nothing detects the change.
- **A full spool** (200,000 events, 2 hours 47 minutes at 20 per second) stops the producer from making new events, on purpose, so that nothing on the disk is dropped. A person has to restore the tunnel. This is designed and covered by a unit test; it was not run for real.
- **A lost machine** is not handled. Kafka's disk is on the k3s server machine, and MongoDB's disk is on the machine where `mongo-0` first started. While the server machine is stopped the Kafka door is closed, and while MongoDB's machine is stopped MongoDB is down; if the machine is lost, so is the disk. A person decides whether to rebuild (`make cluster-up`, then `make up`). [runbook.md](runbook.md), section 2, marks these rows "designed, not run".
- **The monitoring lives in the cloud site it watches.** If the whole cloud site is gone, so are Prometheus and its alerts. That is why `make health` does not ask Prometheus: it asks Docker, WireGuard, the producer, the REST API and Kubernetes directly, and it works with the monitoring stopped (C12, A13). Both views are read by a person.
- **The laptop is a single point of failure** that nothing replaces: asleep or closed, it makes no events, and the cloud cannot tell it from a cut tunnel.
- **Certificates and passwords** are made once by the setup Job and never rotated. A stack that was set up before the two edge names were written into the certificates needs `make down` and `make up` ([runbook.md](runbook.md), section 4).
- **`make scan` has three outcomes:** exit 0 (nothing left), 1 (something is left) and 2 (it could not scan). It never says `CLEAN` when a required check did not run, and it deletes nothing; a leftover is for a person to read and remove.
- **Nothing here decides "I am done working".** A running site costs money by the hour; I quote no price, because I did not read one from AWS for these machines and I did not read a bill. `make destroy` is a separate, explicit command that never runs on a timer, and the scan proves the result (C8).

## What the system does when a part fails

On 12 November the professor asked, for each failure, whether the system still **operates**, **runs degraded** or **shuts down gracefully**. [runbook.md](runbook.md), section 2, answers it for every failure that I thought of. `make health` gives the same three answers for the state the system is in now: OPERATING, DEGRADED or STOPPED (C12). This table keeps to the failures where I know what happened, and says for each whether I ran it.

| Failure | The answer | What `make health` says | Run for real? |
|---|---|---|---|
| The tunnel is cut (a clean `wg-quick down`) | **Runs degraded.** The cloud site keeps running. The edge keeps every event on its disk and sends it, oldest first, when the tunnel is back. Nothing is lost and nothing is stored twice. | DEGRADED. Probe `TUNNEL`. The circuit breaker is open. It names `make tunnel-up`. | Yes: a practice cut, three drills of 183, 182 and 185 seconds and one of 604 seconds (C5, C6, C11, C14). |
| Kafka is stopped (`make kafka-down`) | **Runs degraded.** The tunnel and the edge are fine. Events wait on the edge disk, the breaker opens, and nothing is lost. | DEGRADED. Probe `CLOUD SITE`. Three findings: the Kafka door, the breaker, the Kafka pod. | Yes (C13). |
| MongoDB is stopped (`make mongo-down`) | **Runs degraded.** Kafka keeps taking and keeping the events. Nothing is stored, the REST API's pods are out of service, and the processor restarts until MongoDB is back. Then every event is stored once. | DEGRADED. Findings for the REST API, MongoDB and the processor. | Yes (C13). |
| The monitoring is stopped (`make monitoring-down`) | **The pipeline operates; nobody is watching it.** No alerts, no dashboards, no log search, and `make alerts` fails. | DEGRADED: "the monitoring is down or incomplete". | Seen on 4 December: `make health` said DEGRADED with one finding, the pipeline went on, `make alerts` failed with a time-out error, and all 6,000 events were stored (C13). |
| The spool is full (200,000 events) | **Shuts down gracefully.** The producer waits and makes no new events; nothing on the disk is dropped; it goes on by itself when the cloud takes events again. | STOPPED, at 95 percent of the limit. | Unit test only. |
| The edge containers are not running | **Stopped.** No events are made. The cloud keeps what it has stored. | STOPPED. | Unit test only. |
| The gateway machine is stopped, or my internet address changed | **Runs degraded**, like a cut tunnel (the edge keeps its events). | DEGRADED. Probe `GATEWAY OR INTERNET`. | The gateway machine stopped: yes, once, for 2 minutes 57 seconds; the tunnel came back by itself after the start (C17). A changed address of mine: not run with the probe (the address did change on 1 December, A2, before the probe existed). |
| A cluster machine is stopped, or the laptop is asleep | **Runs degraded**, as the runbook's section 2 says. | DEGRADED, by whichever finding applies. | Designed, not run. |
| The whole cloud site is gone | **Runs degraded, then shuts down.** The edge keeps its events for about 2 hours 47 minutes at 20 per second and then waits. Everything the site had stored is lost, because there is no copy outside the cluster. `make deploy` builds a new, empty site in about 5 minutes. | DEGRADED, probe `GATEWAY OR INTERNET`; STOPPED when the spool is full. | Designed, not run. |

## Risks that remain

The README lists what was and was not run, section by section. These are the risks I would deal with first:

- **The gateway is one machine and a tight coupling.** It is a single point of failure, and the tunnel range is a `/30`, which holds exactly two addresses. A second edge site needs a wider range, one peer and key per edge on the gateway, a Prometheus target per edge, and **its own run name: an event id is the run name plus a number, and MongoDB keeps one document per id, so two edges with the same run name would silently overwrite each other's events** ([design.md](design.md), section 4). Nothing of this is built.
- **Egress.** Data into AWS is free, and the first 100 GB a month out to the internet is free ([EC2 pricing](https://aws.amazon.com/ec2/pricing/on-demand/)). `make egress` reads WireGuard's counters on my laptop. Since the tunnel was last brought up, 4.9 MiB had gone from my laptop into the cloud and 1.8 MiB had come back out, the direction that AWS bills ([egress.txt](evidence/egress.txt)); it is one reading, not a month. I did not take a price above 100 GB from AWS, so none is quoted. The design keeps one Kafka, in the cloud, so that nothing replicates across the tunnel.
- **Encryption gaps.** In transit, everything between the sites is inside WireGuard, Kafka uses mutual TLS and the REST API HTTPS with a login. At rest, the four cloud disks are encrypted ([disks-encrypted.txt](evidence/disks-encrypted.txt)) with the account's default key, which AWS holds; k3s encrypts the Kubernetes Secrets ([k3s-secrets-encryption.txt](evidence/k3s-secrets-encryption.txt)); and FileVault was on for my Mac's disk on 4 December ([filevault.txt](evidence/filevault.txt)). **Not done:** the events are stored as plain documents in MongoDB, on an encrypted disk; the spool on the laptop is a plain SQLite file and the edge keys are plain files, protected only by FileVault; Prometheus and Loki are not encrypted inside the cluster; nothing is encrypted in use ([design.md](design.md), section 7).
- **Single points of failure.** The gateway, the k3s server (one control plane), the one Kafka broker (pinned to the server machine), the one MongoDB (its disk on one machine), Terraform's local state file, and the laptop. **There is no copy of the Kafka or MongoDB data outside the cluster** (no backup and no restore; I evaluated one and did not build it).
- **The firewall follows one address.** A new internet address of mine blocks everything until `make cluster-up` (A2).
- **The NetworkPolicy in front of Kafka's door relies on `externalTrafficPolicy: Local`.** Kubernetes does not define what happens to an address that is rewritten, so this is a behaviour of k3s that I rely on, and a wrong source being refused was not tried (C3, A7); a client without a certificate was refused, but that is Kafka's own rule, not the policy's. There are no Kafka access rules per topic, one REST login, and no rotation.
- **No alert reaches a person, and the monitoring is in the same cloud site** (C6). `EdgeSiteUnreachable` fired in every drill and `EdgeBacklogGrowing` fired in the Kafka test. `CloudNotStoring` cannot fire when MongoDB is down (mistake Y) and I have never seen it fire. The new alert `EventsWaitingInKafka` fired in the second MongoDB test (C13). All four verdicts of the probe were seen on the real sites (`OK`, `TUNNEL`, `CLOUD SITE` and `GATEWAY OR INTERNET`).
- **Clean stops are not crashes.** My hand tests stop a part by scaling it to zero, and its disk is kept (A14). A crash, a lost machine, or a disk that goes with it were not run.
- **Everything ran once or three times, on one network and one Mac.** The rule that drops a second copy ran on the real stack once, in the cut of ten minutes (4 copies, C14), and not in the drills of three minutes; a full spool, a cut other than a clean `wg-quick down`, and the stopping of the server machine or of a worker machine were not run, and the gateway machine was stopped once (C17). The longest outage that I ran was 604 seconds (C14); an outage of an hour or more was not run. The hosts-file trick that gives the producer its two names depends on Docker Desktop for Mac and was not tried on Linux or Windows.
- **The autoscaler was seen, not planned.** The events of the autoscaler show four scale-ups and four scale-downs of the processor in 7.5 hours ([hpa-events.txt](evidence/hpa-events.txt)); I did not run a test whose point was to make it scale. It reads CPU from metrics-server only.
- **Small things left on purpose.** The smoke event says `site: cloud` although it is sent from the edge; two comments in `policies/networkpolicies.yaml` still mention `make netpol-check`, a target that does not exist (changing the annotation would change a live object); the data file of the ten-minute drill has twelve times in whole seconds, because the scrub of that evening cut their fractions (mistake AA), and the report next to it is whole.
- **Older evidence ran older code.** The first build's drill report has the older wording (mistake D), and its smoke output ends with a dead hint (mistake G); the first two drills ran before the circuit breaker existed. The packet says which file belongs to which build.
- **A running site costs money.** The first build ran for about eight hours, the second for about two and the third for about twelve; all three are destroyed and the scans ended `CLEAN` (C8). I did not read the bill.
## AI-assisted work

**Disclosure.** I used Claude (Anthropic) throughout CA4. Claude designed and wrote the first version of nearly everything new in this folder: the Terraform and Ansible changes for the gateway and its route, the Kafka listener and the NetworkPolicy for the edge, the producer's spool and shipper, the probe, the drill, the circuit breaker, `make health` and `make egress`, the check of Kafka's door without a certificate, the edge scripts and the Makefile targets (the hand tests among them), the checks in `make verify`, the scrub, the tests, and, from the saved files in `evidence/`, these two documents. A script that Claude wrote copies the quoted lines and the numbers out of the evidence files; that script is not in the repository, but `make verify` runs `scripts/packetlib.py`, which checks that every quoted line is still a real line of the file it names, in the same order, and that every file of `evidence/` is listed. Claude had no access to my computer, my AWS account or my clusters and ran none of my commands. I ran every command in my own Terminal, in small blocks that Claude wrote, and pasted the output back; the next step depended on what the output showed.

**The AI log** ([ai-guidance-log.md](ai-guidance-log.md)) holds 31 consequential recommendations, each with the official page to read and what was tested and what was not. 30 of those rows carry a *Verified by Amshu* statement, which means that I ran the check on my own computer or AWS account and saved or saw its output. For the other rows the log says that Claude tested the thing in a copy of the repository, which shows that the files agree and that a script's logic works, not that a real program starts, and it says what no one tested.

**Accepted, changed, rejected.**

- *Accepted:* all 31 recommendations are in the repository.
- *Changed after a test or a reading showed a problem:* 30 pieces of Claude's output (the second table of the AI log), among them the first advice after my address changed, the drill's wording and counts, a `make verify` that failed on my Mac, two dead hints from CA3, documents that still said "not yet deployed", a scrub that missed the account digits, an alert that cannot fire in the failure it was named for (Y), a health report that said the wrong thing when MongoDB was down (Z), and a scrub rule that cut twelve numbers out of a drill's data file (AA).
- *Rejected or left unbuilt:* I did not reject a recommendation as a whole. Some things were deliberately not built, and the documents name each: a second edge site, an Alertmanager, Kafka access rules per topic, certificate rotation, encryption of the events by the application before they are stored (the professor's advice), a copy or backup of the Kafka and MongoDB data outside the cluster, a billing alarm, a canary or blue-green release, and a planned test of the autoscaler. Not tried either: an outage longer than ten minutes, a full spool, and the loss of a machine.
- *Where the AI was weakest:* time estimates (B), what a tool or a document says before the real output existed (A, E, G, H, U), the wording of a report (D, Z), which alert covers which failure (Y), a check that was separated from the action it guarded (W), a pattern that was right for what it was made for and wrong for another file (AA), and numbers in a document before they had been read against the files (AB). I treat a sentence from the AI about the real world as unproven until it appears in a file in `evidence/` or in my own Terminal.
- *How the mistakes were found:* the second table of the AI log says. 10 of the 30 were first seen in my real runs or in my Terminal output; 20 were caught by Claude's own review or checks before they reached me, and one of those (Y) was then confirmed by my run. All of them are counted.

**What I should not do with the AI.**

- Treat a sentence of the AI about the real world as true before a file in `evidence/` shows it.
- Let it touch the cluster or the AWS account. It had no access, and every command was run by me.
- Put a check and the action it guards in separate blocks (mistake W): my evidence was pushed once before its check had passed, because I ran the next block by hand. A check and its action belong in one command chain.
- Paste a whole Terminal window without reading it first. My pasted windows held my addresses and the passwords of stacks that no longer exist (all three sites are destroyed); next time I would paste only the end of the output.
- Trust a check that only reads files to show that a program starts, or a sandbox to show what my Mac does (mistake E).
- Let a chain go on after the scrub has said `changed` for a file that should hold nothing private (mistake AA): the scrub reports a change and does not stop.

**Prompts and critiques.** I did not keep the prompts as separate files. The AI log holds, for each recommendation, the critique (what was tested and what was not) and the outcome; the git history shows the order of the work; and the failed attempts are kept (the first build's drill report and smoke output are in `evidence/first-site/`, not replaced).

## Ownership

I own this outcome. I ran every command whose output is in [`evidence/`](evidence/) on my own computer and my own AWS account, I saved that output (cut as the descriptions below say where a line holds an address, an id or my account number), and I am responsible for what this repository says. If any part of it is wrong, that is on me, not on the tools I used to build it.

## Evidence index

Every file in [`evidence/`](evidence/) is listed here with what it holds (70 files). They are the saved terminal output of real runs unless the description says otherwise. The demonstration video is not in the repository; its link is at the top of this packet and in the README.

| File | What it holds |
|---|---|
| [alerts-firing.txt](evidence/alerts-firing.txt) | Third build. `make alerts` while the tunnel was cut: the alert `EdgeSiteUnreachable` firing, with the runbook section to follow. |
| [breaker-log.txt](evidence/breaker-log.txt) | Third build. The producer's own log during the drill: the lines about unconfirmed batches, the connection to Kafka and the circuit breaker (it opens, and it closes after the restore). |
| [cluster-status.txt](evidence/cluster-status.txt) | Third build. The nodes and all the pods of the cloud site, with CPU and memory of the nodes (`make cluster-status`). |
| [destroy-scan.txt](evidence/destroy-scan.txt) | Third build. The end of `make destroy` (Terraform destroyed 28 resources) and the scan of AWS at 06:09 UTC on 5 December (00:09 central): `CLEAN`. |
| [disks-encrypted.txt](evidence/disks-encrypted.txt) | Third build. AWS's `Encrypted` flag of the four disks that carry the project tag. |
| [drill-600-breaker-log.txt](evidence/drill-600-breaker-log.txt) | Third build. The producer's own log during the cut of ten minutes, taken with `docker logs` (only the lines about unconfirmed batches, connections and the circuit breaker, each cut at 400 characters): the breaker opens on the third failure, there are 38 failures in a row, and it closes 2.19 seconds after the producer reconnects. |
| [drill-tunnel-drill-1205-015024.json](evidence/drill-tunnel-drill-1205-015024.json) | Third build. The same drill as numbers. |
| [drill-tunnel-drill-1205-015024.txt](evidence/drill-tunnel-drill-1205-015024.txt) | Third build. The report of the failure drill (the tunnel cut for 185 seconds, 5,200 events), with the circuit breaker in the producer. |
| [drill-tunnel-drill-1205-052313.json](evidence/drill-tunnel-drill-1205-052313.json) | Third build. The same ten-minute drill as numbers. Twelve of its time values (seven `t`, five `oldest`) are whole seconds: the scrub of that evening cut their fractions and I repaired the file by hand (mistake AA); the report above has the right ones. |
| [drill-tunnel-drill-1205-052313.txt](evidence/drill-tunnel-drill-1205-052313.txt) | Third build. The report of the failure drill with a cut of ten minutes (the tunnel down for 604 seconds, 13,600 events at 20 per second): 12,063 events waited on the edge disk, all 13,600 arrived exactly once, and the processor dropped 4 second copies. The date in the name is UTC; it ran at 23:23 on the evening of 4 December, central time. |
| [egress.txt](evidence/egress.txt) | Third build. `make egress`: what the tunnel carried, by direction (the direction that AWS bills, and the free one). |
| [filevault.txt](evidence/filevault.txt) | My Mac: `fdesetup status`, FileVault is on (the disk that holds the producer's spool). |
| [film-rest-demo.txt](evidence/film-rest-demo.txt) | Third build. `make rest-demo` after the runs that the video shows (1,800 events each). |
| [first-site/destroy-scan.txt](evidence/first-site/destroy-scan.txt) | First build. The end of `make destroy` (Terraform destroyed 28 resources) and the scan of AWS: `CLEAN`. |
| [first-site/drill-tunnel-drill-1202-031453.json](evidence/first-site/drill-tunnel-drill-1202-031453.json) | First build. The same drill as numbers: the measurements and the verdict of each check. |
| [first-site/drill-tunnel-drill-1202-031453.txt](evidence/first-site/drill-tunnel-drill-1202-031453.txt) | First build. The report of the failure drill (the tunnel cut for three minutes, 5,200 events). It has the older wording of the report (mistake D). |
| [first-site/redeploy-changed.txt](evidence/first-site/redeploy-changed.txt) | First build. The second `make cluster-up` after my internet address changed: three firewall rules updated in place, and the gateway reported `changed=1` (mistakes A and C). |
| [first-site/rest-demo.txt](evidence/first-site/rest-demo.txt) | First build. `make rest-demo`: the REST API through the tunnel, with and without the login, and the exact count of the drill's run. |
| [first-site/smoke.txt](evidence/first-site/smoke.txt) | First build. `make smoke`: one tagged event from the edge through the tunnel and the whole pipeline and back out of the REST API. It ends with a hint (`make logs-trace`) that does not exist; the first build ran the old code (mistake G). |
| [first-site/tunnel-proof.txt](evidence/first-site/tunnel-proof.txt) | First build (1 December, the code of my first commit). `make tunnel-proof`: the tunnel's handshake and allowed ranges, the names and the certificate, the REST API through the tunnel, and what the Kubernetes API and the node ports answer from outside. |
| [gateway-down-alerts.txt](evidence/gateway-down-alerts.txt) | Third build, hand test with the gateway machine stopped. `make alerts`: `EdgeSiteUnreachable` firing, with the pointer to runbook section 3. |
| [gateway-down-breaker-log.txt](evidence/gateway-down-breaker-log.txt) | Third build, hand test with the gateway machine stopped. The producer's log from the start of the run to the restart (lines about unconfirmed batches, connections and the breaker, each cut at 400 characters): the breaker opens on the third failure, the producer is connected to Kafka again 19 seconds after AWS accepted the start, and the breaker closes 0.36 seconds later, after 14 failures in a row. |
| [gateway-down-health.txt](evidence/gateway-down-health.txt) | Third build, hand test with the gateway machine stopped. `make health` about two minutes after the stop: DEGRADED with two findings, the probe saying `GATEWAY OR INTERNET`, 2,600 events waiting on the edge disk, the breaker open, and the pods of the cloud site all ready. |
| [gateway-down-rest-demo.txt](evidence/gateway-down-rest-demo.txt) | Third build, hand test with the gateway machine stopped, run after the machine was back and the run had ended ("down" is in the name because it belongs to this test). `make rest-demo`: the run `gwdrill`, 9,000 of 9,000 stored, none missing; the REST API's long line is cut by the command itself. |
| [gateway-down-tunnel-status.txt](evidence/gateway-down-tunnel-status.txt) | Third build, hand test with the gateway machine stopped. `make tunnel-status` a little later: the probe says `GATEWAY OR INTERNET` (the three tests all without answer), the producer is not connected to Kafka, 2,801 events wait on the disk and the circuit breaker is open. |
| [gateway-test-times.txt](evidence/gateway-test-times.txt) | Third build, hand test with the gateway machine stopped (run `gwdrill`, 9,000 events). The time on my computer's clock (UTC) when AWS accepted the stop and when it accepted the start: 2 minutes 57 seconds apart. |
| [gateway-up-health.txt](evidence/gateway-up-health.txt) | Third build, hand test with the gateway machine started again. `make health` about two minutes after the start: OPERATING, the REST API answering, the stored number growing, 3 events waiting. |
| [gateway-up-tunnel-status.txt](evidence/gateway-up-tunnel-status.txt) | Third build, hand test with the gateway machine started again. `make tunnel-status`: the probe says `OK`, the producer is connected, 6,894 events made and 6,892 confirmed, the breaker closed. |
| [health-degraded.txt](evidence/health-degraded.txt) | Third build. `make health` while the tunnel was cut: the verdict DEGRADED, with the probe, the breaker and what to type next. |
| [health.txt](evidence/health.txt) | Third build. `make health` while events flowed: the verdict OPERATING and the stored number growing. |
| [hpa-events.txt](evidence/hpa-events.txt) | Third build. `kubectl describe hpa processor` after the drill: the autoscaler's events (size 2 and back to 1). |
| [k3s-secrets-encryption.txt](evidence/k3s-secrets-encryption.txt) | Third build. `k3s secrets-encrypt status` on the server machine: encryption enabled, all hashes match. |
| [kafka-down-alerts.txt](evidence/kafka-down-alerts.txt) | Third build, hand test with Kafka stopped. `make alerts`: `EdgeBacklogGrowing` firing, with the runbook section to follow. |
| [kafka-down-breaker-log.txt](evidence/kafka-down-breaker-log.txt) | Third build, hand test with Kafka stopped. The producer's log: the breaker opens on the third failure and closes 0.42 seconds after Kafka answers again. |
| [kafka-down-health.txt](evidence/kafka-down-health.txt) | Third build, hand test with Kafka stopped. `make health`: DEGRADED, with the three findings. |
| [kafka-down-rest-demo.txt](evidence/kafka-down-rest-demo.txt) | Third build, hand test with Kafka stopped. `make rest-demo` after Kafka came back: the run `kdrill`, 3,000 of 3,000 stored. |
| [kafka-down-tunnel-status.txt](evidence/kafka-down-tunnel-status.txt) | Third build, hand test with Kafka stopped. `make tunnel-status`: the probe says `CLOUD SITE`, events wait on the edge disk, the breaker is open. |
| [kafka-no-client-cert.txt](evidence/kafka-no-client-cert.txt) | Third build. Kafka's door through the tunnel, tried twice: with the laptop's client certificate (accepted) and with none (refused with the TLS alert `bad certificate`). Run on the evening of 4 December; the time inside is UTC. |
| [mongo-down-alerts.txt](evidence/mongo-down-alerts.txt) | Third build, hand test with MongoDB stopped. `make alerts` printed "No alert is pending or firing." while events waited in Kafka: the "before" of mistake Y. |
| [mongo-down-health.txt](evidence/mongo-down-health.txt) | Third build, hand test with MongoDB stopped (run `mdrill`, 9,000 events). `make health` after a wait of 120 seconds that followed the stop: DEGRADED with four findings, two of them worded wrongly and the REST row wrong too (mistake Z); the file keeps the old wording on purpose. |
| [mongo-down-pods.txt](evidence/mongo-down-pods.txt) | Third build, hand test with MongoDB stopped. `kubectl get pods`: `mongo-0` is not in the list, the processor and both REST pods are not ready, the processor has restarted four times. |
| [mongo-down-queries.txt](evidence/mongo-down-queries.txt) | Third build, hand test with MongoDB stopped. Three questions to Prometheus: the producer sends about 20 events per second (A), the processor numbers are empty (B), and 6,366 events wait in Kafka (C). |
| [mongo-down-rest-demo.txt](evidence/mongo-down-rest-demo.txt) | Third build, hand test with MongoDB stopped, after the catch-up. `make rest-demo`: the run `mdrill`, 9,000 of 9,000 stored, none missing. |
| [mongo-retest-alerts-after-up-2.txt](evidence/mongo-retest-alerts-after-up-2.txt) | Third build, the MongoDB test again. `make alerts` about two minutes later: still no alert. |
| [mongo-retest-alerts-after-up.txt](evidence/mongo-retest-alerts-after-up.txt) | Third build, the MongoDB test again. `make alerts` after `make mongo-up`: no alert pending or firing (the time is on the first line). |
| [mongo-retest-alerts.txt](evidence/mongo-retest-alerts.txt) | Third build, the MongoDB test again. `make alerts`: the new alert `EventsWaitingInKafka` firing, with the runbook section to follow. |
| [mongo-retest-health.txt](evidence/mongo-retest-health.txt) | Third build, the MongoDB test again after the fix (run `mdrill2`, 3,000 events). `make health`: DEGRADED with three findings, the REST finding with the corrected wording, and the REST row saying "no answer". |
| [mongo-retest-lag.txt](evidence/mongo-retest-lag.txt) | Third build, the MongoDB test again. The number of events waiting in Kafka for the processor, asked of Prometheus: 2,794 (the alert's limit is 500). |
| [mongo-retest-rest-demo.txt](evidence/mongo-retest-rest-demo.txt) | Third build, the MongoDB test again. `make rest-demo`: the run `mdrill2`, 3,000 of 3,000 stored, none missing. |
| [mongo-up-pods.txt](evidence/mongo-up-pods.txt) | Third build, hand test with MongoDB brought back (`make mongo-up`). `kubectl get pods`: every pod ready, `mongo-0` running again. |
| [monitoring-down-alerts.txt](evidence/monitoring-down-alerts.txt) | Third build, hand test with the monitoring stopped. `make alerts` fails with `error: timed out waiting for the condition`: it does not say that nothing is wrong. |
| [monitoring-down-health.txt](evidence/monitoring-down-health.txt) | Third build, hand test with Prometheus, Loki and Grafana stopped (run `mondrill`, 6,000 events). `make health`: DEGRADED with one finding, the pods of the pipeline ready, the stored number growing. |
| [monitoring-down-rest-demo.txt](evidence/monitoring-down-rest-demo.txt) | Third build, hand test with the monitoring stopped, after `make monitoring-up`. `make rest-demo`: the run `mondrill`, 6,000 of 6,000 stored, none missing. |
| [monitoring-down-smoke.txt](evidence/monitoring-down-smoke.txt) | Third build, hand test with the monitoring stopped. `make smoke`: one tagged event through the whole pipeline and back out of the REST API, PASS in 53 seconds. |
| [monitoring-down-tunnel-status.txt](evidence/monitoring-down-tunnel-status.txt) | Third build, hand test with the monitoring stopped. `make tunnel-status`: the tunnel, the probe and the producer are fine without the monitoring. |
| [prometheus-rules.txt](evidence/prometheus-rules.txt) | Third build. The names of the four alert rules that the restarted Prometheus loaded, among them the new `EventsWaitingInKafka`. |
| [rest-demo.txt](evidence/rest-demo.txt) | Third build. `make rest-demo`, the last time it was run: the REST API through the tunnel and the exact count of the last run (the gateway test's run). Each run of the command writes this file again; the runs of the hand tests have their own copies. |
| [scan-before.txt](evidence/scan-before.txt) | Third build. `make scan` while the site was running (00:59 UTC on 5 December), as a positive control: `LEFTOVERS FOUND`. |
| [second-site/destroy-scan.txt](evidence/second-site/destroy-scan.txt) | Second build. The end of `make destroy` and the scan of AWS: `CLEAN`. |
| [second-site/drill-tunnel-drill-1202-170030.json](evidence/second-site/drill-tunnel-drill-1202-170030.json) | Second build. The same drill as numbers. |
| [second-site/drill-tunnel-drill-1202-170030.txt](evidence/second-site/drill-tunnel-drill-1202-170030.txt) | Second build. The report of the failure drill with the corrected wording. |
| [second-site/redeploy-noop.txt](evidence/second-site/redeploy-noop.txt) | Second build. The second `make cluster-up` changed nothing: `No changes`, and `changed=0` on all four machines. |
| [second-site/rest-demo.txt](evidence/second-site/rest-demo.txt) | Second build. `make rest-demo`. |
| [second-site/smoke.txt](evidence/second-site/smoke.txt) | Second build. `make smoke`. |
| [second-site/tunnel-proof.txt](evidence/second-site/tunnel-proof.txt) | Second build (2 December, from a clean clone). `make tunnel-proof`, as for the first build. |
| [smoke.txt](evidence/smoke.txt) | Third build. `make smoke`. |
| [test.txt](evidence/test.txt) | 5 December, on my Mac: `make test`, 235 tests, all passed. |
| [tunnel-proof.txt](evidence/tunnel-proof.txt) | Third build (4 December, the final code). `make tunnel-proof`. |
| [verify.txt](evidence/verify.txt) | 5 December, on my Mac: `make verify` on the folder before this packet and the AI log were in it. All 56 checks agree. The check of the packet passes when no packet is in the folder, so this run did not read this packet. |
| [wireguard-mode.txt](evidence/wireguard-mode.txt) | Third build. The tunnel container's log line: `tunnel: wg0 is up (kernel)`, so Docker Desktop's kernel has WireGuard and the `wireguard-go` fallback was not used. |
