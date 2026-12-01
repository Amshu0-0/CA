# The gateway: the AWS end of the WireGuard tunnel to the edge site (the laptop).
#
#   laptop --- WireGuard tunnel (UDP) ---> gateway (this machine) ---> the VPC: the nodes, their node ports
#
# Why a machine of its own and not the k3s server? The tunnel does not depend on the cluster, and the cluster does not depend on the
# tunnel: stopping this machine is a failure drill of its own (the edge site then spools rows), and the cluster keeps running.
#
# What makes it a router: it forwards packets that are not addressed to it (source_dest_check is off), the route below sends every
# packet for the tunnel range to it, and Ansible turns on IP forwarding and WireGuard (infra/ansible/roles/wg_gateway).
# It has an Elastic IP, so its public address survives a stop and start. The laptop's tunnel configuration names that address.

# 1. The firewall of the gateway. WireGuard answers nobody who does not hold a key, and only the edge address is let in anyway.
resource "aws_security_group" "gateway" {
  name        = "${local.name}-gateway"
  description = "CA4 gateway: WireGuard and SSH from the admin address only, everything from the cluster nodes"
  vpc_id      = aws_vpc.main.id

  tags = { Name = "${local.name}-gateway-sg" }

  lifecycle {
    precondition {
      condition     = can(cidrnetmask(local.admin_cidr))
      error_message = "admin_cidr in config.yml must be an IPv4 range written as an address followed by a slash and a number, or the word auto."
    }
  }
}

resource "aws_vpc_security_group_ingress_rule" "gateway_wireguard" {
  security_group_id = aws_security_group.gateway.id
  cidr_ipv4         = local.admin_cidr
  ip_protocol       = "udp"
  from_port         = local.config.wireguard_port
  to_port           = local.config.wireguard_port
  description       = "WireGuard tunnel from the edge site: the only data port open to the internet"

  tags = { Name = "${local.name}-gateway-wireguard" }
}

resource "aws_vpc_security_group_ingress_rule" "gateway_ssh" {
  security_group_id = aws_security_group.gateway.id
  cidr_ipv4         = local.admin_cidr
  ip_protocol       = "tcp"
  from_port         = 22
  to_port           = 22
  description       = "SSH, used by Ansible and as the way back in when the tunnel is down"

  tags = { Name = "${local.name}-gateway-ssh" }
}

# Replies for the edge site, and the requests of the cluster to the edge site (Prometheus reads the numbers of the producer through the tunnel).
resource "aws_vpc_security_group_ingress_rule" "gateway_from_nodes" {
  security_group_id            = aws_security_group.gateway.id
  referenced_security_group_id = aws_security_group.cluster.id
  ip_protocol                  = "-1"
  description                  = "Everything from the cluster nodes, so that traffic to and from the edge site can pass"

  tags = { Name = "${local.name}-gateway-from-nodes" }
}

resource "aws_vpc_security_group_egress_rule" "gateway_all_out" {
  security_group_id = aws_security_group.gateway.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
  description       = "Outbound: package downloads, and the tunnel replies"

  tags = { Name = "${local.name}-gateway-all-out" }
}

# 2. The machine. (The route to the tunnel range is part of the route table in network.tf: a route table with inline routes cannot be
#    combined with separate route resources.)
resource "aws_instance" "gateway" {
  ami                         = local.ami
  instance_type               = local.config.gateway_instance_type
  subnet_id                   = aws_subnet.nodes.id
  private_ip                  = local.gateway_ip
  vpc_security_group_ids      = [aws_security_group.gateway.id]
  key_name                    = aws_key_pair.cluster.key_name
  associate_public_ip_address = true

  # A router must accept and send packets whose source or destination is not its own address.
  source_dest_check = false

  root_block_device {
    volume_size           = local.config.gateway_root_volume_gb
    volume_type           = "gp3"
    encrypted             = true
    delete_on_termination = true
  }

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }

  volume_tags = merge(local.tags, { Name = "${local.name}-gateway-root" })
  tags        = { Name = "${local.name}-gateway", Role = "gateway" }

  lifecycle {
    ignore_changes = [ami]
  }
}

# A fixed public address: the laptop's tunnel configuration names it, and it must not change when the gateway is stopped and started.
resource "aws_eip" "gateway" {
  domain   = "vpc"
  instance = aws_instance.gateway.id

  tags = { Name = "${local.name}-gateway-eip" }

  depends_on = [aws_internet_gateway.main]
}
