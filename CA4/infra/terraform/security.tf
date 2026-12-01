# The firewall around the three machines (an AWS security group). Nothing is open except what is listed here.
# The gateway has a security group of its own (gateway.tf).
# Security group descriptions only accept letters, digits, spaces and . _ - : / ( ) # , @ [ ] + = & ; { } ! $ *
# so none of the text below uses apostrophes or quotation marks.
#
# What changed since CA3: the Kubernetes API (6443) and the REST API node port are NOT open to the internet any more.
#   - kubectl reaches the API through an SSH forward (port 22 below), so there is one way in for the administrator.
#   - The edge site reaches the REST API and the Kafka EXTERNAL listener through the WireGuard tunnel: the only source allowed
#     on those two node ports is the tunnel range.

locals {
  # What the administrator's computer may reach from the internet.
  from_admin = {
    ssh = { port = 22, cidr = local.admin_cidr, note = "SSH, used by Ansible, by the kubectl forward and as the way back in when the tunnel is down" }
  }

  # What the edge site may reach, and only through the tunnel: the source is the tunnel range, never the internet.
  from_tunnel = {
    rest           = { protocol = "tcp", port = local.config.rest_node_port, note = "REST API node port, HTTPS with a login, only through the tunnel" }
    kafka_external = { protocol = "tcp", port = local.config.kafka_external_port, note = "Kafka EXTERNAL listener node port, mutual TLS, only through the tunnel" }
    kube_api       = { protocol = "tcp", port = 6443, note = "Kubernetes API through the tunnel (no login: used only to test the route)" }
    ping           = { protocol = "icmp", port = -1, note = "ping from the edge site, to test the route" }
  }

  # What the three machines may send to each other. The source is this same security group, never an address.
  between_nodes = {
    kube_api = { protocol = "tcp", from = 6443, to = 6443, note = "agents talk to the Kubernetes API on the server" }
    kubelet  = { protocol = "tcp", from = 10250, to = 10250, note = "the control plane and metrics-server read each node kubelet" }
    flannel  = { protocol = "udp", from = 8472, to = 8472, note = "pod-to-pod traffic between nodes (VXLAN overlay network)" }
    ping     = { protocol = "icmp", from = -1, to = -1, note = "ping, for troubleshooting" }
  }
}

resource "aws_security_group" "cluster" {
  name        = "${local.name}-cluster"
  description = "CA4 k3s cluster: SSH from one address, node ports only through the tunnel, node-to-node traffic only inside the group"
  vpc_id      = aws_vpc.main.id

  tags = { Name = "${local.name}-cluster-sg" }

  lifecycle {
    precondition {
      condition     = can(cidrnetmask(local.admin_cidr)) && can(cidrnetmask(local.config.tunnel_cidr))
      error_message = "admin_cidr and tunnel_cidr in config.yml must be IPv4 ranges written as an address followed by a slash and a number (admin_cidr may also be the word auto)."
    }
  }
}

resource "aws_vpc_security_group_ingress_rule" "from_admin" {
  for_each = local.from_admin

  security_group_id = aws_security_group.cluster.id
  cidr_ipv4         = each.value.cidr
  ip_protocol       = "tcp"
  from_port         = each.value.port
  to_port           = each.value.port
  description       = each.value.note

  tags = { Name = "${local.name}-${each.key}" }
}

resource "aws_vpc_security_group_ingress_rule" "from_tunnel" {
  for_each = local.from_tunnel

  security_group_id = aws_security_group.cluster.id
  cidr_ipv4         = local.config.tunnel_cidr
  ip_protocol       = each.value.protocol
  from_port         = each.value.port
  to_port           = each.value.port
  description       = each.value.note

  tags = { Name = "${local.name}-tunnel-${each.key}" }
}

resource "aws_vpc_security_group_ingress_rule" "between_nodes" {
  for_each = local.between_nodes

  security_group_id            = aws_security_group.cluster.id
  referenced_security_group_id = aws_security_group.cluster.id
  ip_protocol                  = each.value.protocol
  from_port                    = each.value.from
  to_port                      = each.value.to
  description                  = each.value.note

  tags = { Name = "${local.name}-${each.key}" }
}

resource "aws_vpc_security_group_egress_rule" "all_out" {
  security_group_id = aws_security_group.cluster.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
  description       = "Outbound: image pulls, package downloads and the k3s installer"

  tags = { Name = "${local.name}-all-out" }
}
