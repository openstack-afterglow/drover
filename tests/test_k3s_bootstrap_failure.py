"""Run the rendered server bootstrap failure paths against a local HTTP server."""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from test_k3s_bootstrap import COMMON, _command, _unpack

from drover.models.schemas import K3sCallbackRequest
from drover.services import cloudinit
from drover.services.cloudinit import generate_agent_userdata, generate_server_userdata

TOKEN = "one-time_Callback-token"
REPORTER = "/opt/k3s/report-bootstrap-failure.sh"


@contextmanager
def _api(statuses=(200,), port=0):
    """Answer with each status in turn (the last one repeats); None drops the connection."""
    bodies = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/v1/callback"
            assert self.headers["Content-Type"] == "application/json"
            bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
            status = statuses[min(len(bodies), len(statuses)) - 1]
            if status is None:
                self.connection.shutdown(socket.SHUT_RDWR)
                self.close_connection = True
                return
            self.send_response(status)
            if status == 302:
                self.send_header("Location", "/elsewhere")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", bodies
    finally:
        server.shutdown()
        server.server_close()


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture(params=["curl", "python"])
def client_env(request, tmp_path):
    """Run the reporter with curl, or with Python on a guest that has no curl."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    args_log = tmp_path / "args"
    if request.param == "curl":
        _command(bin_dir, "curl", f'printf "%s\\n" "$*" >> "{args_log}"\nexec "{shutil.which("curl")}" "$@"')
    else:
        _command(bin_dir, "timeout", "shift 3\nexec \"$@\"")
        _command(bin_dir, "python3", f'printf "%s\\n" "$*" >> "{args_log}"\nexec "{sys.executable}" "$@"')
    (bin_dir / "sleep").symlink_to(shutil.which("sleep"))
    return {"PATH": str(bin_dir), "ARGS": str(args_log)}


def _report(tmp_path, env, url, *, token=TOKEN, budget=20, delay=0, step="network_pin"):
    script = tmp_path / "report.sh"
    script.write_text(cloudinit._build_bootstrap_failure_reporter(
        url, token, budget_seconds=budget, initial_delay_seconds=delay,
    ))
    result = subprocess.run(["/bin/bash", str(script), step], env=env, capture_output=True, text=True, timeout=30)
    assert token not in result.stdout + result.stderr
    if Path(env["ARGS"]).exists():
        assert token not in Path(env["ARGS"]).read_text()
    return result, (tmp_path / "bootstrap-failure-reported").exists()


@pytest.mark.parametrize("token", [TOKEN, "quo'te\"back\\slash $(false) `false` __URL__"])
@pytest.mark.parametrize("step", cloudinit._BOOTSTRAP_FAILURES)
def test_reporter_delivers_encoded_body(tmp_path, client_env, token, step):
    with _api() as (url, bodies):
        result, reported = _report(tmp_path, client_env, url, token=token, step=step)
    assert result.returncode == 0, result.stderr
    assert reported
    body, = map(json.loads, bodies)
    assert body == {"token": token, "success": False, "error": cloudinit._BOOTSTRAP_FAILURES[step]}
    assert not K3sCallbackRequest.model_validate(body).success


def test_reporter_survives_late_network(tmp_path, client_env):
    port = _free_port()
    received = []

    def recover():
        time.sleep(1.5)
        with _api(port=port) as (_, bodies):
            deadline = time.monotonic() + 15
            while not bodies and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.2)
            received.extend(bodies)

    thread = threading.Thread(target=recover)
    thread.start()
    result, reported = _report(tmp_path, client_env, f"http://127.0.0.1:{port}", delay=1)
    thread.join()
    assert result.returncode == 0, result.stderr
    assert "retrying in 1s" in result.stderr
    assert reported and len(received) == 1


@pytest.mark.parametrize("status", [408, 425, 429, 503])
def test_reporter_retries_answers_that_precede_token_use(tmp_path, client_env, status):
    with _api((status, status, 200)) as (url, bodies):
        result, reported = _report(tmp_path, client_env, url)
    assert result.returncode == 0, result.stderr
    assert reported and len(bodies) == 3


@pytest.mark.parametrize("status", [302, 400, 403, 422, 500, None])
def test_reporter_never_repeats_a_possibly_processed_request(tmp_path, client_env, status):
    # Repeating a consumed token makes the API fail every waiting operation.
    with _api((status, 200)) as (url, bodies):
        result, reported = _report(tmp_path, client_env, url)
    assert result.returncode == 1
    assert "stopped without retry" in result.stderr
    assert reported and len(bodies) == 1


def test_reporter_gives_up_after_its_budget(tmp_path, client_env):
    started = time.monotonic()
    result, reported = _report(tmp_path, client_env, f"http://127.0.0.1:{_free_port()}", budget=4, delay=1)
    assert result.returncode == 1
    assert "gave up after 4s" in result.stderr
    assert time.monotonic() - started < 15
    assert not reported


def test_reporter_defaults_and_unknown_step(tmp_path):
    script = cloudinit._build_bootstrap_failure_reporter("http://127.0.0.1:1", TOKEN)
    assert "BUDGET_SECONDS=300\n" in script
    assert "--connect-timeout 5 --max-time 15" in script
    result = subprocess.run(["/bin/bash", "-s", "nope"], input=script, capture_output=True, text=True, timeout=5)
    assert result.returncode == 2


# Every place where a server gives up, with the step that it must report.
PATHS = [
    ("ubuntu", "packages", "required_commands"),
    ("ubuntu", "pin", "network_pin"),
    ("ubuntu", "kms", "kms_socket"),
    ("ubuntu", "install", "k3s_install"),
    ("fcos", "pin", "network_pin"),
    ("fcos", "install", "k3s_install"),
    ("fcos", "install-hang", "k3s_install"),
    *((os_type, f"callback-{step}", step) for os_type in ("ubuntu", "fcos")
      for step in ("network_pin", "kubeconfig", "apiserver", "restart_loop", "node_token")),
]


@pytest.mark.parametrize("os_type,failure,step", PATHS, ids=[f"{path[0]}-{path[1]}" for path in PATHS])
def test_every_failure_path_reports_valid_json(tmp_path, os_type, failure, step):
    root = tmp_path / "root"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()

    def local(text):
        for path in ("/opt/k3s", "/etc/rancher", "/var/lib/rancher", "/var/lib/kms", "/var/log"):
            text = text.replace(path, f"{root}{path}")
        # A kubectl installed on the test machine must not win over the stub.
        text = text.replace('export PATH="/usr/local/bin:$PATH"', "")
        return text.replace("seq 1 600", "seq 1 1").replace("seq 1 300", "seq 1 1").replace(
            "seq 1 120", "seq 1 1").replace("SECONDS + 600", "SECONDS + 1").replace(" 15m ", " 1s ")

    with _api() as (url, bodies):
        files, runcmd = _unpack(generate_server_userdata(
            **COMMON, callback_url=url, callback_token=TOKEN, os_type=os_type, barbican_kms_enabled=failure == "kms",
        ))
        for path in ("/opt/k3s", "/etc/rancher/k3s", "/var/lib/rancher/k3s/server", "/var/lib/kms", "/var/log"):
            (root / path.lstrip("/")).mkdir(parents=True)
        guest = root / "opt/k3s"
        for path, content in files.items():
            if path.startswith("/opt/k3s/"):
                (guest / Path(path).name).write_text(local(content))
        _command(guest, "ensure-packages.sh", "echo 'missing: jq'; exit 1" if failure == "packages" else ":")
        pin_env = root / "etc/rancher/k3s/afterglow-primary-network.env"
        pin = "AFTERGLOW_K3S_NODE_IP=192.0.2.10\nAFTERGLOW_K3S_PRIMARY_IFACE=eth0\n"
        _command(guest, "pin-primary-network.sh", "exit 1" if failure == "pin" else f"printf '{pin}' > '{pin_env}'")
        _command(guest, "install_kms.sh", "exit 1")

        real_curl = shutil.which("curl")
        hang = "sleep 20" if failure == "install-hang" else "exit 22"
        _command(bin_dir, "curl", f'case "$*" in *get.k3s.io*) {hang} ;; esac\nexec "{real_curl}" "$@"')
        _command(bin_dir, "kubectl", "exit 1" if step == "apiserver" else ":")
        _command(bin_dir, "systemctl", "echo 9" if step == "restart_loop" else "echo 0")
        for name in ("udevadm", "journalctl"):
            _command(bin_dir, name, ":")

        if failure.startswith("callback-"):
            if step != "network_pin":
                pin_env.write_text(pin)
            if step not in ("network_pin", "kubeconfig"):
                (root / "etc/rancher/k3s/k3s.yaml").write_text("{}")
            command, script = ["/bin/bash", str(guest / "callback.sh")], None
        elif os_type == "fcos":
            command, script = ["/bin/bash", str(guest / "install.sh")], None
        else:
            command, script = ["/bin/sh"], local("\n".join(runcmd))
        result = subprocess.run(
            command, input=script, env=dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}"),
            capture_output=True, text=True, timeout=20,
        )
    assert result.returncode == 1, result.stderr
    body, = map(json.loads, bodies)
    K3sCallbackRequest.model_validate(body)
    assert body["token"] == TOKEN and body["success"] is False
    assert TOKEN not in result.stdout + result.stderr
    assert body["error"] == cloudinit._BOOTSTRAP_FAILURES[step]


def test_fcos_unit_leaves_time_to_report_and_runs_once_after_a_report():
    files, _ = _unpack(generate_server_userdata(**COMMON, callback_url="http://x", callback_token=TOKEN, os_type="fcos"))
    unit = files["/etc/systemd/system/k3s-install.service"]
    assert "TimeoutStartSec=26min\n" in unit
    assert "ConditionPathExists=!/opt/k3s/bootstrap-failure-reported\n" in unit
    assert "timeout -k 10s 15m /bin/bash" in files["/opt/k3s/install.sh"]


@pytest.mark.parametrize("os_type", ["ubuntu", "fcos"])
def test_agents_get_no_reporter(os_type):
    files, _ = _unpack(generate_agent_userdata(**COMMON, server_ip="10.0.0.1", node_token="node-token", os_type=os_type))
    assert REPORTER not in files
