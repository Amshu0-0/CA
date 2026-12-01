# The laptop's end of the WireGuard tunnel, in a small container.
#
# WireGuard itself is part of the Linux kernel, and wg-quick uses the kernel's version when the kernel of Docker Desktop has it. When it does not,
# wg-quick falls back, by itself, to the program wireguard-go (the same protocol in a program, a little slower) and says so in the log. This image
# carries the tools that set the tunnel up, and that program:
#   wireguard-tools           "wg": shows the tunnel (handshake time, bytes)
#   wireguard-tools-wg-quick  "wg-quick": reads the configuration file and creates the interface, the address and the routes
#   wireguard-go              the fallback, used only when the kernel has no WireGuard
#   iproute2, iptables        what wg-quick calls
#   bash                      wg-quick is a bash script
# (Alpine 3.22: wireguard-go is in its community repository, for aarch64 and x86_64.)
FROM alpine:3.22

RUN apk add --no-cache bash iproute2 iptables wireguard-tools wireguard-tools-wg-quick wireguard-go

COPY entrypoint.sh healthcheck.sh /
RUN chmod 0755 /entrypoint.sh /healthcheck.sh

# The producer's numbers are served on this port inside the shared network (compose publishes it on 127.0.0.1 only).
EXPOSE 8001

ENTRYPOINT ["/entrypoint.sh"]
