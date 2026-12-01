import pytest
from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import padding

import bootstrap

EDGE_NAMES = "kafka.ca4.internal,api.ca4.internal"


def certificate(items, secret, key):
    data = dict((name, data) for name, _, data in items)[secret]
    return x509.load_pem_x509_certificate(data[key])


def names(cert):
    san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    return set(san.get_values_for_type(x509.DNSName)), {str(i) for i in san.get_values_for_type(x509.IPAddress)}


def test_the_kafka_and_rest_certificates_carry_the_names_of_the_edge():
    items, _ = bootstrap.build("ca4", EDGE_NAMES)

    for secret, key in (("kafka-tls", "keystore.pem"), ("restapi-tls", "tls.crt")):
        dns, _ = names(certificate(items, secret, key))
        assert {"kafka.ca4.internal", "api.ca4.internal"} <= dns


def test_no_server_address_is_in_any_certificate():
    # The point of the names: the certificates hold no address of the cloud site, only the loopback address that was always there.
    items, report = bootstrap.build("ca4", EDGE_NAMES)

    for secret, key in (("kafka-tls", "keystore.pem"), ("restapi-tls", "tls.crt")):
        assert names(certificate(items, secret, key))[1] == {"127.0.0.1"}

    assert "10.20" not in " ".join(report)


def test_without_the_setting_the_certificates_have_no_edge_name():
    items, _ = bootstrap.build("ca4")
    dns, ips = names(certificate(items, "kafka-tls", "keystore.pem"))
    assert ips == {"127.0.0.1"} and not any(n.endswith(".internal") for n in dns)


def test_the_names_are_read_from_a_list_with_spaces_and_capitals():
    assert bootstrap.edge_names(" Kafka.CA4.internal , api.ca4.internal ,") == ["kafka.ca4.internal", "api.ca4.internal"]
    assert bootstrap.edge_names("") == []


@pytest.mark.parametrize("bad", ["10.20.1.10", "a b", "-x.example", "under_score.example", "x..y", "a" * 64 + ".example", "kafka.ca4.internal,10.1.2.3"])
def test_a_value_that_is_not_a_host_name_stops_before_anything_is_made(bad):
    with pytest.raises(ValueError):
        bootstrap.build("ca4", bad)


def test_thirteen_secrets_as_before():
    items, report = bootstrap.build("ca4", EDGE_NAMES)
    assert len(items) == 13 and len({name for name, _, _ in items}) == 13


def test_the_edge_client_certificate_is_signed_by_the_ca_the_broker_trusts():
    items, _ = bootstrap.build("ca4", EDGE_NAMES)
    ca = certificate(items, "pki-ca", "ca.crt")
    client = certificate(items, "kafka-client-producer", "tls.crt")
    ca.public_key().verify(client.signature, client.tbs_certificate_bytes, padding.PKCS1v15(), client.signature_hash_algorithm)
    assert client.issuer == ca.subject


# ---- a real TLS handshake: the client connects to the loopback address but asks for the edge's NAME, as the edge producer does through its hosts file

def serve_once(cert_path, key_path, count):
    import socket
    import ssl
    import threading

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert_path, key_path)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(count)

    def run():
        for _ in range(count):
            connection, _ = listener.accept()

            try:
                with context.wrap_socket(connection, server_side=True) as tls:
                    tls.recv(1)
            except (OSError, ssl.SSLError):
                pass

        listener.close()

    threading.Thread(target=run, daemon=True).start()
    return listener.getsockname()[1]


def handshake(port, ca_path, name):
    import socket
    import ssl

    context = ssl.create_default_context(cafile=ca_path)

    with socket.create_connection(("127.0.0.1", port), 5) as raw:
        with context.wrap_socket(raw, server_hostname=name) as tls:
            tls.send(b"x")
            return tls.version()


@pytest.mark.parametrize("secret, cert_key, key_key", [("restapi-tls", "tls.crt", "tls.key"), ("kafka-tls", "keystore.pem", "keystore.pem")])
def test_a_client_that_asks_for_the_edge_name_verifies_the_server_and_a_wrong_name_is_refused(tmp_path, secret, cert_key, key_key):
    import ssl

    items, _ = bootstrap.build("ca4", EDGE_NAMES)
    data = dict((name, data) for name, _, data in items)
    (tmp_path / "ca.pem").write_bytes(data["pki-ca"]["ca.crt"])
    (tmp_path / "server.pem").write_bytes(data[secret][cert_key])       # the Kafka file holds the key and the certificate together
    (tmp_path / "key.pem").write_bytes(data[secret][key_key])
    port = serve_once(str(tmp_path / "server.pem"), str(tmp_path / "key.pem"), 3)

    for name in ("kafka.ca4.internal", "api.ca4.internal"):
        assert handshake(port, str(tmp_path / "ca.pem"), name).startswith("TLS")

    with pytest.raises(ssl.SSLCertVerificationError):
        handshake(port, str(tmp_path / "ca.pem"), "other.ca4.internal")
