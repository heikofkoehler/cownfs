"""Certificates and the handshake daemon for the TLS questions. Everything is
made anew in the container; no key is ever in the repository."""
import os
import ssl
import subprocess
import time

from fake import ADDRESSES

DIR = "/tmp/certs"
CONFIG = f"""[debug]
loglevel=0
tls=0
nl=0
[authenticate]
[authenticate.client]
x509.truststore= {DIR}/ca.pem
x509.certificate= {DIR}/host7.pem
x509.private_key= {DIR}/host7.key
"""


def _openssl(*args):
    subprocess.run(["openssl", *args], cwd=DIR, check=True, capture_output=True, timeout=60)


def make_certificates():
    """A CA, one that nobody trusts, two nodes, a host, and two certificates
    that the client must refuse for the second node."""
    os.makedirs(DIR, exist_ok=True)
    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]
    for ca in ("ca", "unknown-ca"):
        _openssl("req", "-x509", *key, "-days", "30", "-subj", f"/CN={ca}",
                 "-keyout", f"{ca}.key", "-out", f"{ca}.pem")
    a, b = ADDRESSES[:2]
    for name, san, ca in (("nodeA", f"IP:{a}", "ca"), ("nodeB", f"IP:{b}", "ca"),
                          ("host7", "DNS:host7", "ca"), ("stranger", f"IP:{b}", "unknown-ca"),
                          ("elsewhere", "IP:127.7.11.99", "ca")):
        _openssl("req", *key, "-subj", f"/CN={name}", "-keyout", f"{name}.key", "-out", f"{name}.csr")
        with open(f"{DIR}/{name}.ext", "w") as f:
            f.write(f"subjectAltName={san}")
        _openssl("x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key",
                 "-CAcreateserial", "-days", "30", "-extfile", f"{name}.ext", "-out", f"{name}.pem")
    with open(f"{DIR}/tlshd.conf", "w") as f:
        f.write(CONFIG)


def context(name, trusts="ca"):
    """TLS 1.3 with the certificate `name`, for clients with one of `trusts`."""
    c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    c.minimum_version = ssl.TLSVersion.TLSv1_3
    c.load_cert_chain(f"{DIR}/{name}.pem", f"{DIR}/{name}.key")
    c.load_verify_locations(f"{DIR}/{trusts}.pem")
    c.verify_mode = ssl.CERT_REQUIRED
    c.set_alpn_protocols(["sunrpc"])
    return c


def start_tlshd():
    """None if it does not stay up, for example without the kernel's side."""
    daemon = subprocess.Popen(["tlshd", "-s", "-c", f"{DIR}/tlshd.conf"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(0.5)
    return daemon if daemon.poll() is None else None
