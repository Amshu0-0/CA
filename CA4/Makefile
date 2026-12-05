# CA4: a cloud site on AWS (Kubernetes with the whole pipeline) and an edge site on this laptop (Docker), joined by one WireGuard tunnel.
#
#   make deploy        the whole thing, from a clean clone, with one command: cloud site, stack, edge site, proof (about 5 minutes: 4 min 58 s measured from a clean clone)
#   make destroy       the opposite: stop the edge site, delete the stack, destroy the machines, and scan AWS for leftovers
#
# The steps inside deploy, one by one:
#   make cluster-up    Terraform builds the network, 3 cluster machines and the gateway; Ansible installs Kubernetes (k3s) and WireGuard
#   make up            apply the stack (kubectl apply -k .), wait until it is running. The passwords and certificates are made inside the cluster
#   make edge-up       configure and start the edge site (two containers: the tunnel end and the producer), wait for the tunnel
#   make tunnel-proof  the evidence that the tunnel works and is the only way in
#
# Needs: terraform, ansible, kubectl, ssh, docker (Docker Desktop on a Mac) and python3, plus AWS credentials, for the cloud targets;
# kubeconform for "make validate"; python3 with PyYAML for "make verify"; python3 with pytest for "make test".
# If the python3 on the laptop lacks those packages, make a venv and point at it:  make verify PYTHON=$HOME/venv-ca4/bin/python
# Every recipe sits on its rule line after a semicolon, so this file has no TAB characters.

PYTHON    ?= python3
NS        ?= ca4
KUBECTL   ?= kubectl
TERRAFORM ?= terraform
TF         = $(TERRAFORM) -chdir=infra/terraform

# Plain text from Terraform: no colour codes. Saved evidence stays readable and grep can find the lines.
TF_CLI_ARGS ?= -no-color
export TF_CLI_ARGS

# Options of the edge run, for example:  make edge-run RUN=drill-1 TOTAL=6000 RATE=20
RUN        ?=
TOTAL      ?=
RATE       ?=
RUN_ARGS    = $(if $(RUN),--run $(RUN)) $(if $(TOTAL),--total $(TOTAL)) $(if $(RATE),--rate $(RATE))

# Extra options for the scripts, for example:  make smoke SMOKE_ARGS="--from cloud"
SMOKE_ARGS ?=
DRILL_ARGS ?=
SCAN_ARGS  ?=
EDGE_DOWN_ARGS ?=
HEALTH_ARGS ?=
EGRESS_ARGS ?=

# The stack targets use the cluster that "make cluster-up" built (its kubeconfig lives in .secrets/ and points at the SSH forward, port 16443).
# A KUBECONFIG that is left over in your terminal is ignored on purpose: a second copy of this repository must use its own cluster.
KUBECONFIG = $(CURDIR)/.secrets/kubeconfig.yaml
export KUBECONFIG

.DEFAULT_GOAL := help
.PHONY: help deploy destroy validate verify test cluster-key cluster-check cluster-plan cluster-up cluster-status cluster-down \
    admin-up admin-status admin-down context up status logs diagnose dry-run down smoke scan teardown images-info \
    edge-keys edge-config edge-up edge-run edge-down edge-logs tunnel-status tunnel-proof tunnel-down tunnel-up rest-demo drill-tunnel alerts scrub \
    kafka-down kafka-up mongo-down mongo-up monitoring-down monitoring-up health egress

help: ; @printf '%s\n' \
    "  One command" \
    "  make deploy          cloud site + stack + edge site + proof, from a clean clone (about 5 minutes)" \
    "  make destroy         remove everything (edge containers, stack, machines) and scan AWS for leftovers" \
    "" \
    "  Cloud site (AWS)" \
    "  make cluster-up      build the network, 3 cluster machines and the gateway (Terraform), then install Kubernetes and WireGuard (Ansible)" \
    "  make cluster-plan    show what Terraform would change (after cluster-up the answer must be: No changes)" \
    "  make cluster-check   static checks of the cluster code: terraform fmt and validate, ansible syntax" \
    "  make cluster-status  show the nodes, all pods, and node CPU and memory" \
    "  make cluster-down    destroy the machines and the network" \
    "  make scan            look in AWS for anything left from this project (after cluster-down it must find nothing)" \
    "  make teardown        make down, then cluster-down, then scan: remove the cloud site and prove it" \
    "" \
    "  Control path (kubectl reaches the cluster through an SSH forward; the Kubernetes API is not open to the internet)" \
    "  make admin-up        open the SSH forward (the stack targets do this by themselves)" \
    "  make admin-status    say whether it is open" \
    "  make admin-down      close it" \
    "" \
    "  Stack (on the cluster)" \
    "  make up              apply the whole stack and wait until it is running" \
    "  make dry-run         ask the cluster what the next make up would change, without changing anything" \
    "  make status          show everything in the namespace" \
    "  make logs            show the processor logs" \
    "  make diagnose        explain why a pod is not ready: states, events and logs (read-only)" \
    "  make smoke           send one tagged event from the edge, through the tunnel, Kafka, processor, MongoDB, and read it back from the REST API" \
    "  make down            delete everything: workloads, disks, Secrets, namespace" \
    "" \
    "  Edge site (this laptop, Docker)" \
    "  make edge-keys       make the laptop's WireGuard key pair (once; cluster-up does it)" \
    "  make edge-config     write the tunnel configuration, the producer settings and the Kafka client certificate" \
    "  make edge-up         config, build, start the two containers, wait for the tunnel" \
    "  make edge-run        start a new run:  make edge-run RUN=drill-1 TOTAL=6000 RATE=20" \
    "  make edge-down       stop the edge site (events waiting on disk are kept)" \
    "  make edge-logs       follow the producer's log" \
    "" \
    "  Tunnel" \
    "  make tunnel-status   where does the connection break, if it does: containers, handshake, probe, producer numbers" \
    "  make tunnel-proof    evidence that the tunnel works and is the only way in (saved in evidence/tunnel-proof.txt)" \
    "  make rest-demo       the documented REST endpoint and calls to it through the tunnel (saved in evidence/rest-demo.txt)" \
    "  make tunnel-down     cut the tunnel on purpose (the failure drill, by hand)" \
    "  make tunnel-up       bring the tunnel back" \
    "  make alerts          the alerts that Prometheus in the cloud site has pending or firing now (works while the tunnel is cut)" \
    "  make health          several signals from outside the thing they watch, and one verdict: OPERATING, DEGRADED or STOPPED (works when the monitoring is down)" \
    "  make egress          what the tunnel carried in each direction: the cloud site's data out (billed) and in (free)" \
    "  make scrub           take your home folder, public addresses and account numbers out of the saved files in evidence/ (before you commit them)" \
    "  make drill-tunnel    the failure drill, automated: cut the tunnel, wait, restore, and check that every event arrived exactly once" \
    "" \
    "  More failure tests by hand (the disks of Kafka and MongoDB are kept, so nothing they stored is lost; each one is undone by its -up command)" \
    "  make kafka-down      stop Kafka: the tunnel works, the edge keeps its events on disk (the probe should say CLOUD SITE)" \
    "  make kafka-up        start Kafka again and wait until it is ready" \
    "  make mongo-down      stop MongoDB: Kafka keeps taking events, nothing is stored" \
    "  make mongo-up        start MongoDB again and wait until it is ready" \
    "  make monitoring-down stop Prometheus, Loki and Grafana: the pipeline does not use them" \
    "  make monitoring-up   start them again (their history starts empty)" \
    "" \
    "  Checks that need no cluster" \
    "  make validate        check every manifest against the Kubernetes schemas, and the edge compose file" \
    "  make verify          check that manifests, programs, cluster code and CA4 requirements agree with each other" \
    "  make test            unit tests of the producer spool, the retries, the duplicate rule, the run count, the keys and the scripts" \
    "  make images-info     list every container image the manifests use"

# ---------------------------------------------------------------- everything, in order

deploy: ; $(MAKE) --no-print-directory cluster-up && $(MAKE) --no-print-directory up && $(MAKE) --no-print-directory edge-up && \
    $(MAKE) --no-print-directory tunnel-proof && \
    echo && echo "Deployed. Cloud site, stack, edge site and tunnel are up, and the proof passed. Next: make smoke, make rest-demo, make drill-tunnel."

destroy: ; $(MAKE) --no-print-directory edge-down EDGE_DOWN_ARGS=--wipe || true ; $(MAKE) --no-print-directory teardown

# ---------------------------------------------------------------- the cloud site

cluster-key: ; bash scripts/make-key.sh

cluster-check: cluster-key ; $(TF) init -input=false > /dev/null && $(TF) fmt -check -recursive && $(TF) validate && \
    cd infra/ansible && ansible-playbook -i syntax-inventory.ini --syntax-check site.yml

cluster-plan: cluster-key edge-keys ; $(TF) init -input=false > /dev/null && $(TF) plan -input=false

# The laptop's WireGuard key pair is made first: Ansible puts its public key into the gateway's configuration.
# The gateway's public key comes back the same way (.secrets/edge/gateway.pub), and "make edge-config" puts it into the laptop's configuration.
cluster-up: cluster-key edge-keys ; $(TF) init -input=false > /dev/null && \
    $(TF) apply -input=false -auto-approve && \
    $(TF) output -raw ansible_inventory > infra/ansible/inventory.ini && \
    cd infra/ansible && ansible-playbook site.yml && \
    echo "Cloud site is up. Next: make up   (the kubeconfig is $(KUBECONFIG); kubectl reaches the cluster through an SSH forward that make opens for you)"

cluster-status: admin-up ; $(KUBECTL) get nodes -o wide && $(KUBECTL) get pods -A && \
    ($(KUBECTL) top nodes || echo "(metrics-server needs about a minute after the cluster starts; run: kubectl top nodes)")

cluster-down: ; bash scripts/admin-tunnel.sh stop ; $(TF) init -input=false > /dev/null && $(TF) destroy -input=false -auto-approve && \
    rm -f infra/ansible/inventory.ini infra/ansible/known_hosts "$(CURDIR)/.secrets/kubeconfig.yaml" \
        "$(CURDIR)/.secrets/edge/gateway.pub" "$(CURDIR)/.secrets/edge/wg0.conf" "$(CURDIR)/.secrets/edge/producer.env" && \
    rm -rf "$(CURDIR)/.secrets/edge/pki" && \
    echo "Cloud site destroyed. (The laptop's WireGuard key pair and the SSH key are kept in .secrets/.)"

# Looks in AWS for anything that is left from this project: everything tagged Project=<project_tag> (infra/config.yml), and everything that costs money.
# Exit code 0 = nothing is left. Options, for example:  make scan SCAN_ARGS="--all-regions"
scan: ; $(PYTHON) scripts/cleanup-scan.py $(SCAN_ARGS)

# Everything of the cloud site away, and the proof. The stack is deleted only if the cluster still answers; the machines and the network are
# always destroyed; then the scan waits up to 3 minutes for AWS's tag index to catch up. The command fails if anything is left.
teardown: ; bash scripts/admin-tunnel.sh start > /dev/null 2>&1 || true ; \
    if $(KUBECTL) --request-timeout=10s get namespace kube-system > /dev/null 2>&1; then \
        $(MAKE) --no-print-directory down || echo "make down did not finish. The machines are destroyed next, and that removes the stack with them."; \
        echo; echo "What is left inside Kubernetes (no ca4 namespace, no volumes):"; $(KUBECTL) get namespace; $(KUBECTL) get pv; echo; \
    else echo "The cluster does not answer, so there is no stack to delete: going on to destroy the machines."; fi ; \
    $(MAKE) --no-print-directory cluster-down && $(PYTHON) scripts/cleanup-scan.py --wait 180 $(SCAN_ARGS)

# ---------------------------------------------------------------- the control path

admin-up: ; bash scripts/admin-tunnel.sh start

admin-status: ; bash scripts/admin-tunnel.sh status

admin-down: ; bash scripts/admin-tunnel.sh stop

# ---------------------------------------------------------------- checks that need no cluster

validate: ; $(KUBECTL) kustomize . | kubeconform -strict -summary - && kubeconform -strict -summary producer/smoke && \
    docker compose -f edge/docker-compose.yml config --quiet && echo "edge/docker-compose.yml is valid"

verify: ; $(PYTHON) scripts/verify_ca4.py

# Evidence that you saved with tee holds your home folder (make echoes the command). Run this before the files of evidence/ go to Git; make verify fails while one is not clean.
scrub: ; $(PYTHON) scripts/scrub-evidence.py

test: ; $(PYTHON) -m pytest tests -q

images-info: ; @grep -rhoE 'image: [^ ]+' --include='*.yaml' . | sort | uniq -c | sort -rn

# ---------------------------------------------------------------- the stack

context: admin-up ; @if [ ! -f "$(KUBECONFIG)" ]; then echo "There is no cluster yet: $(KUBECONFIG) does not exist. Run:  make cluster-up"; exit 1; fi ; \
    echo "kubectl context: $$($(KUBECTL) config current-context)   (kubeconfig: $(KUBECONFIG))"

# Nothing has to be prepared before this: the Job "bootstrap" in the stack makes the passwords and certificates (as Secrets) inside the cluster.
# The pods that need them start by themselves a short while after the Job ends. The two exporters can restart once or twice while Kafka and
# MongoDB are still starting (an exporter that cannot reach its target at the start stops, and Kubernetes starts it again); that is normal.
# A Job's pod template cannot be changed once it exists, so if kubectl refuses to apply a changed bootstrap Job, the finished Job is deleted and
# the stack applied again (the Job then finds all 13 Secrets and changes nothing).
# There is no producer to wait for: it runs at the edge site (make edge-up).
up: context ; ( $(KUBECTL) apply -k . || { echo "kubectl reported an error. If it says that the Job bootstrap cannot be changed, the finished Job is replaced and the stack applied again:" ; \
      $(KUBECTL) -n $(NS) delete job bootstrap --ignore-not-found && $(KUBECTL) apply -k . ; } ) && \
    ( $(KUBECTL) -n $(NS) wait --for=condition=complete job/bootstrap --timeout=300s && \
      $(KUBECTL) -n $(NS) rollout status statefulset/mongo --timeout=420s && \
      $(KUBECTL) -n $(NS) rollout status statefulset/kafka --timeout=420s && \
      $(KUBECTL) -n $(NS) rollout status deployment/processor --timeout=300s && \
      $(KUBECTL) -n $(NS) rollout status deployment/restapi --timeout=300s && \
      $(KUBECTL) -n $(NS) rollout status deployment/kafka-exporter --timeout=420s && \
      $(KUBECTL) -n $(NS) rollout status deployment/mongodb-exporter --timeout=420s && \
      $(KUBECTL) -n $(NS) rollout status deployment/prometheus --timeout=300s && \
      $(KUBECTL) -n $(NS) rollout status deployment/loki --timeout=300s && \
      $(KUBECTL) -n $(NS) rollout status daemonset/alloy --timeout=300s && \
      $(KUBECTL) -n $(NS) rollout status deployment/grafana --timeout=300s && \
      echo "Stack is up. Next: make edge-up   (the edge site and the tunnel)" ) || \
    { echo "The stack is not up yet. Read the first error above, then run:  make diagnose   (it is safe to run make up again)"; exit 1; }

# Asks the cluster's API server what "kubectl apply -k ." would change, and changes nothing (a server-side dry run). Run it after "make up":
# every object must say "unchanged".
DRY_RUN ?= server
dry-run: context ; $(KUBECTL) apply -k . --dry-run=$(DRY_RUN)

status: admin-up ; $(KUBECTL) -n $(NS) get all,pvc,configmap,secret,hpa,networkpolicy,serviceaccount,role,rolebinding -o wide

logs: admin-up ; $(KUBECTL) -n $(NS) logs deployment/processor --tail=40

diagnose: admin-up ; NS=$(NS) KUBECTL=$(KUBECTL) bash scripts/diagnose.sh

# One tagged event from the edge site, through the tunnel and the whole pipeline, and back out of the REST API (also through the tunnel).
smoke: admin-up ; NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/smoke-test.py $(SMOKE_ARGS)

down: admin-up ; $(KUBECTL) delete -k . --ignore-not-found --wait=true && echo "Deleted. Check:  kubectl get namespace $(NS)   (it should say NotFound)"

# ---------------------------------------------------------------- the edge site and the tunnel

edge-keys: ; $(PYTHON) scripts/edge.py keys

edge-config: admin-up ; NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/edge.py config $(RUN_ARGS)

edge-up: admin-up ; NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/edge.py up $(RUN_ARGS)

edge-run: admin-up ; NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/edge.py run $(RUN_ARGS)

edge-down: ; $(PYTHON) scripts/edge.py down $(EDGE_DOWN_ARGS)

edge-logs: ; docker logs --tail 40 -f ca4-edge-producer

tunnel-status: ; NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/edge.py status

# Several signals, each taken from outside the thing it watches (the laptop's Docker and WireGuard, the producer's own numbers, the REST API through the
# tunnel, Kubernetes through the SSH forward), and one verdict: OPERATING, DEGRADED or STOPPED. None of them needs Prometheus, Loki or Grafana, so it
# answers when the monitoring is down. It reads the stored number twice, 5 seconds apart, so it takes about 10 seconds. The SSH forward is opened if it can
# be; if it cannot, the Kubernetes checks are skipped and say so. Options:  make health HEALTH_ARGS="--save evidence/health.txt"   (--strict: exit 1 unless OPERATING)
health: ; bash scripts/admin-tunnel.sh start > /dev/null 2>&1 || true ; NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/edge.py health $(HEALTH_ARGS)

# What the tunnel carried since it came up, by direction: the cloud site's data OUT (the direction AWS bills) and IN (free). Needs only the edge containers.
egress: ; $(PYTHON) scripts/edge.py egress $(EGRESS_ARGS)

tunnel-proof: admin-up ; mkdir -p evidence && NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/edge.py proof --save evidence/tunnel-proof.txt

rest-demo: admin-up ; mkdir -p evidence && NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/edge.py rest --save evidence/rest-demo.txt

# The failure drill by hand: cut the tunnel inside the wg container. The producer container shares that container's network, keeps running,
# and keeps its events on disk. Never stop or restart the wg container for this: the producer would lose its network.
tunnel-down: ; docker exec ca4-edge-wg wg-quick down wg0 && echo "The tunnel is DOWN. The producer keeps making events and keeps them on disk. Look: make tunnel-status. Bring it back: make tunnel-up"

tunnel-up: ; docker exec ca4-edge-wg wg-quick up wg0 && echo "The tunnel is UP again. The events on disk are sent now, oldest first. Look: make tunnel-status"

# The alerts that Prometheus (in the cloud site) has pending or firing now. It asks the Prometheus pod through the SSH forward, not through
# the tunnel, so it works while the tunnel is cut. EdgeSiteUnreachable shows here as "firing" (the drills saw it 23 seconds after the cut; by its
# rule it is "pending" for the first 15 seconds of silence), with an "action" line that names the runbook section to follow. If kubectl fails,
# make stops with its message.
alerts: admin-up ; @out="$$($(KUBECTL) -n $(NS) exec deployment/prometheus -- wget -qO- http://localhost:9090/api/v1/alerts)" && \
    { echo "$$out" | grep -o -E '"(alertname|state)":"[A-Za-z]+"|"(summary|action)":"[^"]*"' || echo "No alert is pending or firing." ; }

# The failure drill, automated and measured (needs the stack and the edge site running). Options:  make drill-tunnel DRILL_ARGS="--outage 180 --total 6000"
drill-tunnel: admin-up ; NS=$(NS) KUBECTL=$(KUBECTL) TERRAFORM=$(TERRAFORM) $(PYTHON) scripts/drill-tunnel.py $(DRILL_ARGS)

# More failure tests by hand, like tunnel-down and tunnel-up: one part of the cloud site is scaled to zero pods and, later, back to one.
# The disks of Kafka and MongoDB are kept when they are scaled to zero (persistentVolumeClaimRetentionPolicy whenScaled: Retain), so nothing that they
# stored is lost, and the edge keeps what Kafka has not confirmed. What to look at, and what the runbook says: runbook.md, sections 2, 4, 5 and 6.
kafka-down: admin-up ; $(KUBECTL) -n $(NS) scale statefulset/kafka --replicas=0 && \
    echo "Kafka is DOWN (its disk is kept). The tunnel works and the producer keeps its events on disk. Look: make tunnel-status (the probe should say CLOUD SITE), and after about a minute make alerts (EdgeBacklogGrowing). Bring it back: make kafka-up"

kafka-up: admin-up ; $(KUBECTL) -n $(NS) scale statefulset/kafka --replicas=1 && $(KUBECTL) -n $(NS) rollout status statefulset/kafka --timeout=420s && \
    echo "Kafka is UP again. The events on the edge disk are sent now, oldest first. Look: make tunnel-status, then make rest-demo for the count of the run"

mongo-down: admin-up ; $(KUBECTL) -n $(NS) scale statefulset/mongo --replicas=0 && \
    echo "MongoDB is DOWN (its disk is kept). Kafka keeps taking events and nothing is stored. Look: make status, and after about 2 minutes make alerts (EventsWaitingInKafka is the alert for this). Bring it back: make mongo-up"

mongo-up: admin-up ; $(KUBECTL) -n $(NS) scale statefulset/mongo --replicas=1 && $(KUBECTL) -n $(NS) rollout status statefulset/mongo --timeout=420s && \
    echo "MongoDB is UP again. The processor stores what it missed and drops any second copy. Look: make rest-demo for the count of the run"

monitoring-down: admin-up ; $(KUBECTL) -n $(NS) scale deployment/prometheus deployment/loki deployment/grafana --replicas=0 && \
    echo "Monitoring is DOWN (Prometheus, Loki, Grafana). The pipeline does not use them. Look: make smoke and make tunnel-status still work, and make alerts will now fail with an error. Bring it back: make monitoring-up"

monitoring-up: admin-up ; $(KUBECTL) -n $(NS) scale deployment/prometheus deployment/loki deployment/grafana --replicas=1 && \
    $(KUBECTL) -n $(NS) rollout status deployment/prometheus --timeout=300s && $(KUBECTL) -n $(NS) rollout status deployment/loki --timeout=300s && \
    $(KUBECTL) -n $(NS) rollout status deployment/grafana --timeout=300s && \
    echo "Monitoring is UP again, with an empty history (its data lives in the pods). Look: make alerts"
