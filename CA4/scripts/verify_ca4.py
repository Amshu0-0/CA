# "make verify": do the files of this repository agree with each other? Needs no cluster, no AWS and no Docker; only python3 and PyYAML.
#
# CA4 writes the same fact in several places (the tunnel range is in the Terraform firewall rules, in two NetworkPolicies, in Prometheus and in
# the diagram; the two names that stand for the server are in the Kafka manifest, in the certificate Job, in the edge settings). A manifest cannot compute these, so
# a typo in one place would only show up as a connection that does not work. This script reads them all from their places and compares.
# Every check prints one line: ok, or FAIL with what differs. The exit code is 0 only when everything is ok.

import ipaddress
import json
import re
import sys
from pathlib import Path

import yaml

import packetlib
import scrublib

ROOT = Path(__file__).resolve().parent.parent
DOCUMENT_RATE = 20   # events per second: the rate that the documents use when they say how long the spool holds
failures = []
checks = 0


def check(name, condition, detail=""):
    global checks
    checks += 1
    print(("  ok    " if condition else "  FAIL  ") + name + ("" if condition else ("   -> " + detail if detail else "")))

    if not condition:
        failures.append(name)


def text(path):
    return (ROOT / path).read_text()


def docs(path):
    return [d for d in yaml.safe_load_all(text(path)) if d]


def config():
    values = {}

    for line in text("infra/config.yml").splitlines():
        found = re.match(r"^([a-z_0-9]+):[ \t]*\"?([^#\"\n]*?)\"?[ \t]*(?:#.*)?$", line)

        if found:
            values[found.group(1)] = found.group(2)

    return values


def find(kind, name, path):
    for d in docs(path):
        if d.get("kind") == kind and d["metadata"]["name"] == name:
            return d

    return None


def main():
    cfg = config()
    vpc, subnet = ipaddress.ip_network(cfg["vpc_cidr"]), ipaddress.ip_network(cfg["subnet_cidr"])
    tunnel, edge_lan = ipaddress.ip_network(cfg["tunnel_cidr"]), ipaddress.ip_network(cfg["edge_lan_cidr"])
    gw_ip, edge_ip = ipaddress.ip_address(cfg["tunnel_gateway_ip"]), ipaddress.ip_address(cfg["tunnel_edge_ip"])
    server_ip = str(subnet[int(cfg["server_host_number"])])
    kafka_port, rest_port = cfg["kafka_external_port"], cfg["rest_node_port"]

    print("The address plan (infra/config.yml)")
    check("the cloud subnet lies inside the VPC", subnet.subnet_of(vpc), f"{subnet} is not inside {vpc}")
    k3s_pods, k3s_services = ipaddress.ip_network("10.42.0.0/16"), ipaddress.ip_network("10.43.0.0/16")    # the defaults of k3s
    ranges = {"VPC": vpc, "tunnel": tunnel, "edge network": edge_lan, "k3s pods": k3s_pods, "k3s services": k3s_services}
    clashes = [f"{a} {ranges[a]} and {b} {ranges[b]}" for i, a in enumerate(ranges) for b in list(ranges)[i + 1:] if ranges[a].overlaps(ranges[b])]
    check("VPC, tunnel range, edge network and the two ranges of k3s do not overlap", not clashes, "; ".join(clashes))
    check("both tunnel ends lie inside the tunnel range and are different", gw_ip in tunnel and edge_ip in tunnel and gw_ip != edge_ip)
    check("the tunnel range is a /30 (two usable addresses: one per end)", tunnel.prefixlen == 30)
    hosts = [int(cfg["gateway_host_number"]), int(cfg["server_host_number"])] + [int(cfg["agent_first_host_number"]) + i for i in range(int(cfg["agent_count"]))]
    check("gateway, server and agents have different fixed addresses inside the subnet", len(set(hosts)) == len(hosts) and all(0 < h < subnet.num_addresses - 1 for h in hosts), str(hosts))
    check("the node ports are in the Kubernetes range (30000-32767)", 30000 <= int(kafka_port) <= 32767 and 30000 <= int(rest_port) <= 32767)

    print("\nThe edge door of Kafka")
    kafka = docs("kafka/kafka.yaml")
    statefulset = next(d for d in kafka if d["kind"] == "StatefulSet")
    container = statefulset["spec"]["template"]["spec"]["containers"][0]
    env = {e["name"]: e.get("value", "") for e in container["env"]}
    kafka_name, api_name = cfg["kafka_name"], cfg["api_name"]
    check("Kafka advertises the edge's name for it (kafka_name) and the node port", f"EXTERNAL://{kafka_name}:{kafka_port}," in env["KAFKA_ADVERTISED_LISTENERS"] + ",", env["KAFKA_ADVERTISED_LISTENERS"])
    check("the EXTERNAL listener exists and uses TLS", "EXTERNAL://0.0.0.0:9095" in env["KAFKA_LISTENERS"] and "EXTERNAL:SSL" in env["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"])
    service = next(d for d in kafka if d["kind"] == "Service" and d["metadata"]["name"] == "kafka-external")
    check("Service kafka-external publishes the configured node port", service["spec"]["ports"][0]["nodePort"] == int(kafka_port), str(service["spec"]["ports"]))
    check("the node port keeps the caller's address (externalTrafficPolicy Local)", service["spec"].get("externalTrafficPolicy") == "Local")
    check("the Kafka pod is pinned to the server node (the address that Kafka advertises)", statefulset["spec"]["template"]["spec"].get("nodeSelector") == {"ca4/role": "server"})
    check("the node label that the pin needs is set by the k3s server role", "ca4/role=server" in text("infra/ansible/roles/k3s_server/templates/config.yaml.j2"))

    print("\nNames, not addresses (no host address of the cloud site is written in a manifest, a program or a script)")
    job = find("Job", "bootstrap", "bootstrap/job.yaml")
    job_env = {e["name"]: e.get("value") for e in job["spec"]["template"]["spec"]["containers"][0].get("env", [])}
    is_name = lambda value: re.fullmatch(r"[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+", value) is not None and not re.fullmatch(r"[0-9.]+", value)
    check("kafka_name and api_name are host names (not IP addresses) and are different", is_name(kafka_name) and is_name(api_name) and kafka_name != api_name, f"{kafka_name} {api_name}")
    check("the certificate Job carries the same two names (EDGE_ACCESS_NAMES)", sorted((job_env.get("EDGE_ACCESS_NAMES") or "").split(",")) == sorted([kafka_name, api_name]), str(job_env))
    edge_compose = yaml.safe_load(text("edge/docker-compose.yml"))
    wg_hosts = edge_compose["services"]["wg"].get("extra_hosts", [])
    check("the tunnel container's hosts entries lead both names to the server's address, from the environment", len(wg_hosts) == 2 and wg_hosts[0].startswith("${KAFKA_NAME") and wg_hosts[1].startswith("${API_NAME") and all("${CLOUD_SERVER_IP" in h for h in wg_hosts), str(wg_hosts))
    check("no other service sets hosts (the producer shares the tunnel container's hosts file)", "extra_hosts" not in edge_compose["services"]["producer"])
    cloud_hosts = [str(subnet[int(cfg["gateway_host_number"])]), server_ip] + [str(subnet[int(cfg["agent_first_host_number"]) + i]) for i in range(int(cfg["agent_count"]))]
    pattern = re.compile(r"(?<![0-9.])(" + "|".join(re.escape(a) for a in cloud_hosts) + r")(?![0-9])")
    skipped = {"infra/config.yml", "scripts/verify_ca4.py", "README.md", "runbook.md", "design.md", "integritypacket.md", "ai-guidance-log.md"}         # the plan itself and the documents about it
    # What Terraform and Ansible write while they run. They hold the addresses by design (the state of the cloud site, the list of its machines), they are
    # not part of the project, and Git ignores them (.gitignore). The state and its backup stay on the laptop after "make destroy".
    written_by_the_tools = ("infra/terraform/terraform.tfstate", "infra/ansible/inventory.ini", "infra/ansible/known_hosts")
    where = []

    for path in ROOT.rglob("*"):
        parts = set(path.relative_to(ROOT).parts)
        relative = str(path.relative_to(ROOT))

        if not path.is_file() or parts & {".secrets", ".git", "__pycache__", "tests", ".terraform", "evidence", "node_modules", ".pytest_cache", ".ruff_cache"} or relative in skipped or relative.startswith(written_by_the_tools) or path.suffix in (".csv", ".png", ".zip", ".pdf"):
            continue

        try:
            for number, line in enumerate(path.read_text().splitlines(), 1):
                if pattern.search(line):
                    where.append(f"{relative}:{number}")
        except (UnicodeDecodeError, OSError):
            continue

    check("the gateway's, the server's and the agents' addresses (" + ", ".join(cloud_hosts) + ") are written only in infra/config.yml and the documents", not where, "; ".join(where[:8]))

    print("\nWho may come in, and what may go out (NetworkPolicies, Prometheus)")
    policies = [d for f in ("policies/networkpolicies.yaml", "policies/observability.yaml") for d in docs(f) if d.get("kind") == "NetworkPolicy"]
    names = [p["metadata"]["name"] for p in policies]
    check("every NetworkPolicy has a unique name", len(names) == len(set(names)))
    check("default-deny exists", "default-deny-all" in names)
    external = next((p for p in policies if p["metadata"]["name"] == "kafka-external-ingress"), None)
    blocks = [rule["from"][0]["ipBlock"]["cidr"] for rule in external["spec"]["ingress"]] if external else []
    check("kafka-external-ingress lets in only the tunnel range, on port 9095", blocks == [str(tunnel)] and external["spec"]["ingress"][0]["ports"][0]["port"] == 9095, str(blocks))
    prometheus = next(p for p in policies if p["metadata"]["name"] == "prometheus-egress")
    cidrs = [t["ipBlock"]["cidr"] for rule in prometheus["spec"]["egress"] for t in rule["to"] if "ipBlock" in t]
    check("prometheus-egress reaches the edge producer through the tunnel range", cidrs == [str(tunnel)], str(cidrs))
    config_map = find("ConfigMap", "prometheus-config", "observability/prometheus.yaml")
    prometheus_config = yaml.safe_load(config_map["data"]["prometheus.yml"])
    producer_job = next(j for j in prometheus_config["scrape_configs"] if j["job_name"] == "producer")
    check("Prometheus scrapes the edge producer at the tunnel address of the laptop", producer_job["static_configs"][0]["targets"] == [f"{edge_ip}:8001"], str(producer_job))
    alerts = yaml.safe_load(config_map["data"]["alerts.yml"])
    rules = {r["alert"]: r for g in alerts["groups"] for r in g["rules"]}
    check("the alert rules parse, EdgeSiteUnreachable exists, and EventsWaitingInKafka reads Kafka's own lag numbers (they exist when no processor pod is ready)",
          "EdgeSiteUnreachable" in rules and "EventsWaitingInKafka" in rules and "kafka_consumergroup_lag" in rules["EventsWaitingInKafka"]["expr"]
          and "processor_" not in rules["EventsWaitingInKafka"]["expr"])
    bootstrap_egress = next(p for p in policies if p["metadata"]["name"] == "bootstrap-egress")
    check("bootstrap-egress names the cloud subnet", str(subnet) in [t["ipBlock"]["cidr"] for t in bootstrap_egress["spec"]["egress"][0]["to"] if "ipBlock" in t])
    check("26 NetworkPolicies (25 of CA3 and kafka-external-ingress)", len(policies) == 26, str(len(policies)))

    print("\nThe REST API")
    rest = [d for d in docs("restapi/restapi.yaml") if d["kind"] == "Service" and d["spec"].get("type") == "NodePort"]
    check("the REST node port equals rest_node_port", bool(rest) and rest[0]["spec"]["ports"][0]["nodePort"] == int(rest_port))
    shared = find("ConfigMap", "pipeline-config", "config/pipeline-config.yaml")["data"]
    check("REST_PORT equals the container port 8443", shared["REST_PORT"] == "8443")

    print("\nThe cloud code (Terraform and Ansible)")
    network, security, gateway = text("infra/terraform/network.tf"), text("infra/terraform/security.tf"), text("infra/terraform/gateway.tf")
    check("the VPC route sends the tunnel range to the gateway", "local.config.tunnel_cidr" in network and "aws_instance.gateway.primary_network_interface_id" in network)
    check("the gateway machine does not check source and destination (it routes)", re.search(r"source_dest_check\s*=\s*false", gateway) is not None)
    check("the gateway has a fixed public address (Elastic IP)", "aws_eip" in gateway)
    ingress = re.findall(r'resource "aws_vpc_security_group_ingress_rule" "[a-z_]+" \{.*?\n\}', security + gateway, flags=re.S)
    check("there are inbound rules to look at (the pattern found them)", len(ingress) >= 5, str(len(ingress)))
    check("no inbound security rule is open to 0.0.0.0/0 (outbound is open, inbound never)", not any("0.0.0.0/0" in rule for rule in ingress))
    from_tunnel = re.search(r'resource "aws_vpc_security_group_ingress_rule" "from_tunnel" \{.*?\n\}', security, flags=re.S)
    check("the node ports are opened to the tunnel range only", from_tunnel is not None and "local.config.tunnel_cidr" in from_tunnel.group(0))
    wireguard = re.search(r'resource "aws_vpc_security_group_ingress_rule" "gateway_wireguard" \{.*?\n\}', gateway, flags=re.S)
    check("WireGuard listens on the configured UDP port, and only the admin address may send to it",
          wireguard is not None and 'ip_protocol       = "udp"' in wireguard.group(0) and "local.config.wireguard_port" in wireguard.group(0) and "local.admin_cidr" in wireguard.group(0))
    check("the Ansible playbook installs the gateway role", "wg_gateway" in text("infra/ansible/site.yml"))
    check("the tunnel configuration carries the MTU and the TCP MSS clamp", "TCPMSS" in text("infra/ansible/roles/wg_gateway/templates/wg0.conf.j2") and "MTU" in text("infra/ansible/roles/wg_gateway/templates/wg0.conf.j2"))
    check("the kubeconfig points at the SSH forward port", "admin_forward_port" in text("infra/ansible/site.yml") and cfg["admin_forward_port"] == "16443")

    print("\nImages and versions")
    version = text("VERSION").strip()
    tags = set()

    for path in ROOT.rglob("*.yaml"):
        tags.update(re.findall(r"ghcr\.io/amshu0-0/ca4-[a-z]+:([0-9.]+)", path.read_text()))

    check("every image of this project has the tag in VERSION", tags == {version}, f"VERSION is {version}, the manifests use {sorted(tags)}")

    print("\nEdge site")
    compose = yaml.safe_load(text("edge/docker-compose.yml"))
    check("the producer shares the network of the tunnel container", compose["services"]["producer"].get("network_mode") == "service:wg")
    check("the tunnel container has NET_ADMIN and nothing else added", compose["services"]["wg"].get("cap_add") == ["NET_ADMIN"])
    check("the edge network address has a default equal to edge_lan_cidr", f"{edge_lan}" in compose["networks"]["edge"]["ipam"]["config"][0]["subnet"])
    check("the producer image copies every program file it needs", all(name in text("producer/Dockerfile") for name in ("producer.py", "spool.py", "shipper.py", "probe.py", "restcall.py")))
    check("the processor image copies store.py and the REST image copies runs.py", "store.py" in text("processor/Dockerfile") and "runs.py" in text("restapi/Dockerfile"))

    print("\nMonitoring")
    dashboard = json.loads(text("observability/grafana/dashboards/pipeline.json"))
    ids = [p["id"] for p in dashboard["panels"]]
    check("the dashboard parses and its panel ids are unique", len(ids) == len(set(ids)))
    check("the dashboard has the edge panels", any("Edge site" in p.get("title", "") for p in dashboard["panels"]))

    print("\nThe documents agree with the code")
    runbook = text("runbook.md")
    readme = text("README.md")
    design = text("design.md")
    headings = {(int(n), t.strip()) for n, t in re.findall(r"^## (\d+)\. (.+)$", runbook, flags=re.M)}
    pointers = re.findall(r"runbook\.md, section (\d+) \(([^)]+)\)", text("observability/prometheus.yaml"))
    missing = [f"section {n} ({t})" for n, t in pointers if (int(n), t) not in headings]
    check("every alert points to a section of runbook.md that exists, by number and title", len(pointers) == 4 and not missing, "missing: " + ", ".join(missing) if missing else "the four alerts name their sections")

    targets = set(re.findall(r"^([a-z][a-z0-9-]*):", text("Makefile"), flags=re.M))
    named = set()

    for name, content in (("README.md", readme), ("runbook.md", runbook), ("design.md", design)):
        for span in re.findall(r"`(make [^`]+)`", content) + re.findall(r"^(make [^\n]+)$", content, flags=re.M):
            named.add((name, span.split()[1]))

    unknown = sorted(f"{doc}: make {target}" for doc, target in named if target not in targets)
    check("every make command that the README, the runbook and the design page name is a target of the Makefile", len(named) > 20 and not unknown, "; ".join(unknown))

    generated = (".secrets/", "evidence/", "infra/ansible/inventory.ini", "infra/ansible/known_hosts", "terraform.tfstate", ".terraform")
    paths = set()

    for name, content in (("README.md", readme), ("runbook.md", runbook), ("design.md", design)):
        for span in re.findall(r"`([^`\n]+)`", content):
            looks_like_address_or_platform = re.fullmatch(r"\d+\.\d+\.\d+\.\d+/\d+", span) or span.startswith("linux/")

            if re.fullmatch(r"[A-Za-z0-9_./-]+", span) and "/" in span and not looks_like_address_or_platform and not span.startswith(("http", "/", "./")) and not span.startswith(generated):
                paths.add((name, span.rstrip("/")))

    # The workflows live at the root of the repository, one folder above CA4.
    absent = sorted(f"{doc}: {path}" for doc, path in paths if not (ROOT / path).exists() and not (path.startswith(".github/") and (ROOT.parent / path).exists()))
    check("every file or folder that the README, the runbook and the design page name exists", len(paths) >= 5 and not absent, "; ".join(absent) if absent else f"only {len(paths)} paths found")

    broken = []

    for name, content in (("README.md", readme), ("runbook.md", runbook), ("design.md", design)):
        for target in re.findall(r"\]\(([^)\s]+)\)", content):
            target = target.split("#")[0]

            if target and not target.startswith(("http", "../", "mailto:")) and not (ROOT / target).exists() and not (target.startswith(".github/") and (ROOT.parent / target).exists()):
                broken.append(f"{name}: {target}")

    check("every link in the README, the runbook and the design page points to a file that exists (links that leave this folder are not checked)", not broken, "; ".join(broken))

    real = sum(len(re.findall(r"^kind: NetworkPolicy$", text(f), flags=re.M)) for f in ("policies/networkpolicies.yaml", "policies/observability.yaml"))
    said = re.search(r"\| NetworkPolicies \| \d+ \| (\d+) \(", readme)
    check("the README says how many NetworkPolicies there are, and it is right", bool(said) and int(said.group(1)) == real, f"README says {said.group(1) if said else '?'}, the files hold {real}")


    spool_default = re.search(r'"SPOOL_MAX_EVENTS", "(\d+)"', text("producer/producer.py"))
    limit = int(spool_default.group(1)) if spool_default else 0
    hours, minutes = divmod(round(limit / DOCUMENT_RATE / 60), 60)
    wanted = (f"{limit:,}", f"{hours} hours {minutes} minutes")
    lacking = [f"{doc}: {phrase}" for doc, content in (("README.md", readme), ("runbook.md", runbook)) for phrase in wanted if phrase not in content]

    if wanted[0] not in design:
        lacking.append(f"design.md: {wanted[0]}")

    check("the spool limit and the time it holds, as the documents state them, are what the code says", bool(limit) and not lacking, "; ".join(f"missing {x}" for x in lacking) if lacking else f"{wanted[0]} events, {wanted[1]} at {DOCUMENT_RATE} events per second")

    # The circuit breaker of the shipper: the numbers in the documents are the defaults in the code.
    shipper_code = text("producer/shipper.py")
    defaults = {name: re.search(r"\b" + name + r"=(\d+)", shipper_code) for name in ("failure_threshold", "trial_batch", "ramp_factor", "batch_size")}
    threshold, trial, factor, full = (int(found.group(1)) if found else 0 for found in defaults.values())
    steps = []
    size = trial

    while trial and factor > 1 and size < full:
        steps.append(size)
        size *= factor

    words = {2: "two", 3: "three", 4: "four", 5: "five"}.get(threshold, str(threshold))
    wanted_breaker = (f"{words} failures in a row", ", ".join(str(step) for step in steps))
    lacking = [f"{doc}: {phrase}" for doc, content in (("README.md", readme), ("runbook.md", runbook), ("design.md", design)) for phrase in wanted_breaker if phrase not in content]
    check("the circuit breaker, as the documents state it (failures in a row, the trial, the slow start), is what the code says",
          bool(threshold and trial and steps) and not lacking, "; ".join(f"missing {x}" for x in lacking) if lacking else f"{words} failures, a trial of {trial}, then {', '.join(str(step) for step in steps[1:])}, then {full}")

    packet = packetlib.check_documents(ROOT)
    check("every line that the Integrity Packet quotes is a line of its evidence file, every evidence file is listed in it, and its links lead to files (when the packet is in this folder)",
          packet is None or not packet[0], "; ".join(packet[0][:6]) if packet and packet[0] else (packet[1] if packet else "the packet is not in this folder yet"))

    print("\nNothing secret in the repository")
    secret_patterns = [r"-----BEGIN [A-Z ]*PRIVATE KEY-----", r"AKIA[0-9A-Z]{16}", r"^PrivateKey\s*=\s*[A-Za-z0-9+/]{43}=\s*$"]
    leaks = []

    for path in ROOT.rglob("*"):
        parts = set(path.relative_to(ROOT).parts)

        if not path.is_file() or parts & {".secrets", ".git", "__pycache__", "tests", ".terraform", "node_modules"} or path.suffix in (".csv", ".png", ".zip", ".pdf"):
            continue

        try:
            content = path.read_text()
        except (UnicodeDecodeError, OSError):
            continue

        for pattern in secret_patterns:
            if re.search(pattern, content, flags=re.M) and path.name != "verify_ca4.py":
                leaks.append(f"{path.relative_to(ROOT)} ({pattern[:20]}...)")

    check("no private key, AWS access key or WireGuard private key is in a file", not leaks, "; ".join(leaks))
    check(".secrets/ is ignored by Git", ".secrets/" in text(".gitignore"))

    print("\nThe saved evidence is safe to publish")
    unclean, refused = scrublib.findings(ROOT / "evidence", scrublib.dataset_addresses(ROOT), ROOT)
    saved = len(scrublib.evidence_files(ROOT / "evidence"))
    check(f"no text file of evidence/ holds a public address, an EC2 host name, an AWS id, a 12-digit number, a home folder path, or a key ({saved} files looked at)",
          not unclean and not refused, "; ".join(unclean[:6]) + ("; delete these, they hold a key: " + "; ".join(refused) if refused else "") + "   (run: make scrub)")

    print()

    if failures:
        print(f"RESULT: FAIL - {len(failures)} of {checks} checks failed: " + "; ".join(failures))
        sys.exit(1)

    print(f"RESULT: PASS - {checks} checks, every one agrees")


if __name__ == "__main__":
    main()
