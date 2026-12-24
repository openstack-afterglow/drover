"""Local render and execution coverage for the guest preflight and payload cache."""

import base64
import gzip
import hashlib
import json
import os
import shlex
import subprocess
import sys

import pytest
import yaml

from drover.services.cloudinit import generate_agent_userdata, generate_server_userdata

VERSION = "v1.34.6+k3s1"
COMMON = {"primary_network_id": "network-id", "cluster_name": "test", "k3s_version": VERSION}


def _server(**options):
    return generate_server_userdata(**COMMON, callback_url="https://callback.example", callback_token="test-only", **options)


def _unpack(result):
    payload = base64.b64decode(result.data)
    if result.config_drive:
        doc = json.loads(payload)
        files = {}
        for entry in doc["storage"]["files"]:
            contents = entry["contents"]
            data = base64.b64decode(contents["source"].split(",", 1)[1])
            if contents.get("compression") == "gzip":
                data = gzip.decompress(data)
            files[entry["path"]] = data.decode()
        return files, None
    doc = yaml.safe_load(gzip.decompress(payload))
    assert "package_update" not in doc and "packages" not in doc
    return {entry["path"]: entry["content"] for entry in doc["write_files"]}, doc["runcmd"]


def _check_scripts(files, runcmd):
    scripts = {name: script for name, script in files.items() if script.startswith("#!/bin/bash")}
    if runcmd:
        scripts["runcmd"] = "\n".join(runcmd)
        subprocess.run(["/bin/sh", "-n"], input=scripts["runcmd"], text=True, check=True)
        if "K3S_INSTALL" in scripts["runcmd"]:
            scripts["server installer"] = scripts["runcmd"].split("|| exit 1\n", 1)[1].split("\nK3S_INSTALL", 1)[0]
    for name, script in scripts.items():
        result = subprocess.run(["/bin/bash", "-n"], input=script, text=True, capture_output=True)
        assert result.returncode == 0, (name, result.stderr)


@pytest.mark.parametrize("os_type", ["ubuntu", "fcos"])
@pytest.mark.parametrize("mode", ["single", "ha-init", "ha-join"])
@pytest.mark.parametrize("plugins", [False, True])
def test_server_userdata_syntax(os_type, mode, plugins):
    options = {"os_type": os_type}
    if mode == "ha-init":
        options["cluster_init"] = True
    elif mode == "ha-join":
        options.update(join_url="https://10.0.0.1:6443", ha_node_token="test-only")
    if plugins:
        options.update(
            cloud_conf="[Global]\n",
            plugin_manifests=[{"name": name, "content": "apiVersion: v1\nkind: List\nitems: []"} for name in (
                "occm", "cinder_csi", "manila_csi", "octavia_ingress", "keystone_auth"
            )],
            needs_external_cloud_provider=True,
            extra_server_args=["--disable=traefik"],
            extra_tls_sans=["test.example"],
            barbican_kms_enabled=os_type == "ubuntu",
        )
    files, runcmd = _unpack(_server(**options))
    _check_scripts(files, runcmd)
    callback = files["/opt/k3s/callback.sh"]
    assert "sleep 5" not in callback
    assert "seq 1 600" in callback and "seq 1 300" in callback
    assert "SECONDS + 600" in callback
    assert "get --raw='/livez'" in callback
    if os_type == "ubuntu":
        assert "ensure-packages.sh curl jq" + (" podman file" if plugins else "") + ");" in runcmd[0]
    else:
        assert "/opt/k3s/ensure-packages.sh" not in files
        assert "INSTALL_K3S_SKIP_SELINUX_RPM=true" in files["/opt/k3s/install.sh"]


@pytest.mark.parametrize("os_type", ["ubuntu", "fcos"])
@pytest.mark.parametrize("gpu", [False, True])
def test_agent_userdata_syntax(os_type, gpu):
    files, runcmd = _unpack(generate_agent_userdata(
        **COMMON, server_ip="10.0.0.1", node_token="test-only", os_type=os_type,
        gpu_required=gpu, occm_enabled=True, extra_agent_args=["--node-label=example.org/test=on"],
    ))
    _check_scripts(files, runcmd)
    join = files["/opt/k3s/agent-join.sh"]
    assert "prepare_k3s_payload" in join and "pin-primary-network.sh" in join
    assert ("ensure-packages.sh curl jq" in join) == (os_type == "ubuntu")
    assert ("nvidia-container-runtime" in join) == gpu


def _command(directory, name, body):
    path = directory / name
    path.write_text("#!/bin/bash\nset -e\n" + body)
    path.chmod(0o755)
    return path


@pytest.mark.parametrize("case", ["present", "install", "retry", "failure"])
def test_apt_preflight(tmp_path, case):
    files, _ = _unpack(_server())
    _command(tmp_path, "curl", ":")
    if case == "present":
        _command(tmp_path, "jq", ":")
    trace = tmp_path / "trace"
    _command(tmp_path, "sleep", ":")
    _command(tmp_path, "timeout", 'echo "timeout $*" >> "$TRACE"\nshift 3\nexec "$@"')
    _command(tmp_path, "apt-get", '''
if [[ "$*" == *" install "* ]]; then
    [[ "${!#}" == jq ]] || exit 99
    case "$CASE" in
        failure) exit 1 ;;
        retry) if [[ ! -e "$BIN/attempted" ]]; then : > "$BIN/attempted"; exit 1; fi ;;
    esac
    printf '#!/bin/bash\\nexit 0\\n' > "$BIN/jq"
    /bin/chmod +x "$BIN/jq"
fi
''')
    # No system curl/jq/apt can leak into this test.
    env = dict(os.environ, PATH=str(tmp_path), BIN=str(tmp_path), TRACE=str(trace), CASE=case)
    result = subprocess.run(
        ["/bin/bash", "-s", "--", "curl", "jq"], input=files["/opt/k3s/ensure-packages.sh"],
        env=env, capture_output=True, text=True, timeout=5,
    )
    if case == "present":
        assert not trace.exists()
    else:
        attempt = [
            "timeout -k 5s 45s apt-get -o APT::Update::Error-Mode=any update",
            "timeout -k 5s 90s apt-get -y -o DPkg::Lock::Timeout=15 install jq",
        ]
        assert trace.read_text().splitlines() == attempt * (1 if case == "install" else 2)
    assert result.returncode == (1 if case == "failure" else 0)
    assert result.stdout == ("required bootstrap commands unavailable after APT retry: jq\n" if case == "failure" else "")


def test_server_reports_missing_tools_without_curl_or_jq(tmp_path):
    _, runcmd = _unpack(_server())
    ensure = _command(tmp_path, "ensure", "echo 'required bootstrap commands unavailable after APT retry: curl jq'; exit 1")
    _command(tmp_path, "timeout", 'shift 3\nexec "$@"')
    (tmp_path / "python3").symlink_to(sys.executable)
    (tmp_path / "sitecustomize.py").write_text('''
import contextlib
import json
import urllib.request

@contextlib.contextmanager
def urlopen(request, *, timeout):
    print(json.dumps([request.full_url, request.get_header("Content-type"), timeout, json.loads(request.data)]))
    yield

urllib.request.urlopen = urlopen
''')
    result = subprocess.run(
        ["/bin/sh"], input=runcmd[0].replace("/opt/k3s/ensure-packages.sh", shlex.quote(str(ensure))),
        env=dict(os.environ, PATH=str(tmp_path), PYTHONPATH=str(tmp_path)), capture_output=True, text=True, timeout=5,
    )
    assert result.returncode == 1
    assert json.loads(result.stdout) == [
        "https://callback.example/v1/callback", "application/json", 30,
        {"token": "test-only", "success": False, "error": "required bootstrap commands unavailable after APT retry: curl jq"},
    ]


@pytest.mark.parametrize("machine,arch,binary", [("x86_64", "amd64", "k3s"), ("aarch64", "arm64", "k3s-arm64")])
@pytest.mark.parametrize("case", ["hit", "bad_binary", "bad_archive", "no_archive", "wrong_version", "unavailable", "bad_manifest"])
def test_verified_payload_cache(tmp_path, machine, arch, binary, case):
    files, _ = _unpack(_server())
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    cache = tmp_path / "cache"
    version_dir = cache / VERSION
    version_dir.mkdir(parents=True)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    images_dir = tmp_path / "images"
    archive = f"k3s-airgap-images-{arch}.tar.zst"
    (version_dir / binary).write_bytes(b"cached binary")
    (version_dir / archive).write_bytes(b"cached image archive")
    checksums = tmp_path / "checksums"
    entries = [f"{hashlib.sha256((version_dir / name).read_bytes()).hexdigest()}  {name}" for name in (binary, archive)]
    checksums.write_text("\n".join(entries if case != "bad_manifest" else entries[:1]))
    if case == "bad_binary":
        (version_dir / binary).write_bytes(b"bad")
    elif case == "bad_archive":
        (version_dir / archive).write_bytes(b"bad")
    elif case == "no_archive":
        (version_dir / archive).unlink()
    trace = tmp_path / "trace"
    _command(scripts, "uname", f"echo {machine}")
    _command(scripts, "curl", 'echo "${!#}" >> "$TRACE"\n[[ "$CASE" != unavailable ]] || exit 22\ncat "$CHECKSUMS"')
    helper = files["/opt/k3s/k3s-payload.sh"].replace(
        "/opt/k3s-cache", str(cache),
    ).replace("/var/lib/rancher/k3s/agent/images", shlex.quote(str(images_dir))).replace("/usr/local/bin", shlex.quote(str(bin_dir)))
    version = VERSION if case != "wrong_version" else "v1.34.7+k3s1"
    result = subprocess.run(
        ["/bin/bash", "-eu"], input=helper + f'\nprepare_k3s_payload {version}\necho "$INSTALL_K3S_SKIP_DOWNLOAD"\n',
        env=dict(os.environ, PATH=f"{scripts}:{os.environ['PATH']}", TRACE=str(trace), CHECKSUMS=str(checksums), CASE=case),
        text=True, capture_output=True, check=True, timeout=5,
    )
    if case in {"no_archive", "wrong_version"}:
        assert not trace.exists()
    else:
        assert trace.read_text().strip() == f"https://github.com/k3s-io/k3s/releases/download/{VERSION}/sha256sum-{arch}.txt"
    if case == "hit":
        assert result.stdout == "binary\n"
        assert (bin_dir / "k3s").read_bytes() == b"cached binary"
        assert os.access(bin_dir / "k3s", os.X_OK)
        assert (images_dir / archive).read_bytes() == b"cached image archive"
    else:
        assert result.stdout == "false\n"
        assert list(bin_dir.iterdir()) == []
        assert not images_dir.exists()
