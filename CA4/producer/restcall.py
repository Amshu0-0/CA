# One call to the REST API from the edge site, through the tunnel. Used by make rest-demo, make smoke and the tunnel drill.
#
#   docker exec -e REST_USER -e REST_PASSWORD ca4-edge-producer python restcall.py /stats
#
# It runs inside the edge container, which shares the network of the WireGuard container, so the request really travels through the tunnel.
# The REST API speaks HTTPS only: the certificate is checked against the CA file (the same file that the producer uses for Kafka), and the
# name in REST_ADDRESS (api.ca4.internal, from infra/config.yml) is one of the names in that certificate. The login comes from the environment (docker exec -e NAME takes the value from the
# caller's environment, so the password does not appear in any command line). Output: first line "HTTP <status>", then the body.

import base64
import http.client
import os
import ssl
import sys


def get(path, address, ca_file, user, password, timeout=8):
    host, _, port = address.rpartition(":")
    context = ssl.create_default_context(cafile=ca_file)
    connection = http.client.HTTPSConnection(host, int(port), timeout=timeout, context=context)
    headers = {}

    if user:
        headers["Authorization"] = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()

    try:
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        return response.status, response.read().decode("utf-8", "replace")
    finally:
        connection.close()


def main():
    if len(sys.argv) != 2 or not sys.argv[1].startswith("/"):
        sys.exit("usage: restcall.py /path   (for example /stats or /runs/RUN?expected=100)")

    address = os.environ.get("REST_ADDRESS", "")

    if not address:
        sys.exit("REST_ADDRESS is not set (name:port of the REST API, for example api.ca4.internal:30080). make edge-config writes it into .secrets/edge/producer.env")

    ca_file = os.environ.get("KAFKA_SSL_CA_FILE", "/etc/pki/kafka-client/ca.crt")

    try:
        status, body = get(sys.argv[1], address, ca_file, os.environ.get("REST_USER", ""), os.environ.get("REST_PASSWORD", ""))
    except (OSError, ssl.SSLError, http.client.HTTPException) as error:
        print("ERROR " + error.__class__.__name__ + ": " + str(error)[:300])
        sys.exit(2)

    print(f"HTTP {status}")
    print(body)


if __name__ == "__main__":
    main()
