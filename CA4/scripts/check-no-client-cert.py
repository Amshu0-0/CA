# Does the Kafka door of the cloud site refuse a client that shows no certificate?
#
# Run it from the CA4 folder while the edge site is up (make edge-up). It runs INSIDE the producer container, because only there are the
# tunnel, the name kafka.ca4.internal and the certificate files of the edge site in place:
#
#   docker exec -i ca4-edge-producer python - < scripts/check-no-client-cert.py
#
# It opens two connections to the Kafka door (kafka.ca4.internal:30092) through the tunnel. Both check the broker's certificate against the CA
# of the stack. The first shows the laptop's client certificate, the second shows none. It sends no Kafka request and changes nothing.
#
#   expected: the first is ACCEPTED (the broker keeps the connection open and waits for a request) and the second is REFUSED
#             (the broker's setting is KAFKA_SSL_CLIENT_AUTH=required, so a client without a certificate never gets in).
#   it ends with "RESULT: PASS" (exit code 0), or "RESULT: NOT AS EXPECTED" (exit code 1). NO ANSWER means that the tunnel or the door is down,
#   and then the test says nothing: bring the tunnel up (make tunnel-up) and run it again.
#
# It needs only the standard library. The settings come from the container's environment (PROBE_KAFKA and the KAFKA_SSL_* files of the edge
# configuration); CHECK_WAIT_SECONDS (default 4) is how long it waits for the broker to say something after the handshake.
import datetime
import os
import socket
import ssl
import sys

host, port = os.environ["PROBE_KAFKA"].rsplit(":", 1)
wait = float(os.environ.get("CHECK_WAIT_SECONDS", "4"))
print("KAFKA DOOR: WITH AND WITHOUT A CLIENT CERTIFICATE  " + datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))
print("Both tries go through the tunnel to " + host + ":" + port + " and check the broker's certificate against the CA of the stack.")


def try_connect(label, with_certificate):
    ctx = ssl.create_default_context(cafile=os.environ["KAFKA_SSL_CA_FILE"])

    if with_certificate:
        ctx.load_cert_chain(os.environ["KAFKA_SSL_CERT_FILE"], os.environ["KAFKA_SSL_KEY_FILE"])

    try:
        raw = socket.create_connection((host, int(port)), 5)
    except OSError as error:
        return "NO ANSWER (" + type(error).__name__ + "): the tunnel or the Kafka door is down, so this test says nothing"

    try:
        with raw:
            with ctx.wrap_socket(raw, server_hostname=host) as tls:
                tls.settimeout(wait)
                print("  " + label + ": the TLS handshake finished on our side (" + tls.version() + ")")

                try:
                    data = tls.recv(1)
                except socket.timeout:
                    return "ACCEPTED (the broker kept the connection open and waited for a Kafka request)"

                if data == b"":
                    return "REFUSED (the broker closed the connection)"

                return "ANSWERED with data (unexpected)"
    except ssl.SSLError as error:
        return "REFUSED (" + str(error).split(" (_ssl")[0] + ")"
    except (ConnectionResetError, BrokenPipeError) as error:
        return "REFUSED (" + type(error).__name__ + ": the broker dropped the connection)"
    except OSError as error:
        return "NO ANSWER (" + type(error).__name__ + "): this test says nothing"


with_result = try_connect("with the laptop's client certificate", True)
print("  -> " + with_result)
without_result = try_connect("without any client certificate", False)
print("  -> " + without_result)
print()

if with_result.startswith("ACCEPTED") and without_result.startswith("REFUSED"):
    print("RESULT: PASS - Kafka accepts the client that shows a certificate of the stack's CA and refuses the client that shows none")
    sys.exit(0)

print("RESULT: NOT AS EXPECTED - read the two lines above")
sys.exit(1)
