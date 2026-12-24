"""Private, bounded Helm subprocesses. CLI diagnostics are never propagated."""

import asyncio
import hashlib
import json
import os
import tempfile
from contextlib import ExitStack, contextmanager, suppress
from copy import deepcopy
from pathlib import Path

import httpx
import yaml

from drover.services import execution_safety


class HelmError(RuntimeError):
    pass


def chart_values(chart, inputs):
    values = deepcopy(chart["defaults"])
    for key, paths in chart["input_mapping"].items():
        value = inputs[key]
        if key == "container_mode" and value == "none":
            continue  # ARC's default is an unprivileged runner without a sidecar.
        for path in [paths] if isinstance(paths, str) else paths:
            *parents, leaf = path.split(".")
            target = values
            for parent in parents:
                target = target.setdefault(parent, {})
            target[leaf] = value
    return values


async def download_chart(source, digest, destination):
    """Download a bounded archive over HTTPS and verify bytes before invoking Helm."""
    checksum = hashlib.sha256()
    size = 0
    try:
        async with asyncio.timeout(90), httpx.AsyncClient(timeout=15, trust_env=False) as client:
            url = httpx.URL(source)
            for _ in range(6):
                if url.scheme != "https" or not url.host or url.userinfo:
                    raise HelmError("chart_download_failed")
                async with client.stream("GET", url) as response:
                    if response.is_redirect and response.next_request is not None:
                        url = response.next_request.url
                        continue
                    if response.is_redirect and "location" in response.headers:
                        url = url.join(response.headers["location"])
                        continue
                    response.raise_for_status()
                    with destination.open("xb") as archive:
                        async for chunk in response.aiter_bytes():
                            size += len(chunk)
                            if size > 32 * 1024 * 1024:
                                raise HelmError("chart_download_failed")
                            checksum.update(chunk)
                            archive.write(chunk)
                    break
            else:
                raise HelmError("chart_download_failed")
    except (httpx.HTTPError, httpx.InvalidURL, TimeoutError, OSError):
        raise HelmError("chart_download_failed") from None
    if "sha256:" + checksum.hexdigest() != digest:
        raise HelmError("chart_checksum_mismatch")


def chart_name(chart):
    return chart.get("name") or chart["source"].rsplit("/", 1)[-1]


class Helm:
    def __init__(self, kubeconfig: str, binary: str = "helm"):
        self.kubeconfig = kubeconfig
        self.binary = binary

    def __enter__(self):
        self.resources = ExitStack()
        try:
            self.root = Path(self.resources.enter_context(tempfile.TemporaryDirectory(prefix="drover-app-")))
            self.home = self.root / "home"
            self.home.mkdir(mode=0o700)
            self.config = self.resources.enter_context(self._private_file(self.kubeconfig))
            return self
        except BaseException:
            self.resources.close()
            raise

    def __exit__(self, *exc):
        self.resources.close()

    @contextmanager
    def _private_file(self, text):
        # Unnamed/unlinked immediately, so even SIGKILL cannot strand sensitive files on disk.
        with tempfile.TemporaryFile(mode="w+b", dir=self.root) as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(text.encode())
            stream.seek(0)
            yield stream

    @staticmethod
    def _fd_path(stream):
        return f"/dev/fd/{stream.fileno()}"

    async def run(self, args, *, mutation=False, output=False, timeout=60, values=None):
        if mutation:
            await execution_safety.checkpoint()
        else:
            await execution_safety.ownership_checkpoint()
        env = {"PATH": os.defpath + ":/usr/local/bin", "HOME": str(self.home)}
        for key in ("HELM_CACHE_HOME", "HELM_CONFIG_HOME", "HELM_DATA_HOME"):
            env[key] = str(self.home / key.lower())
        self.config.seek(0)
        files = [self.config.fileno()]
        if values is not None:
            args = [*args, "--values", self._fd_path(values)]
            files.append(values.fileno())
        launch = asyncio.create_task(asyncio.create_subprocess_exec(
            self.binary, *args, "--kubeconfig", self._fd_path(self.config), cwd=self.root, env=env, pass_fds=files,
            stdout=asyncio.subprocess.PIPE if output else asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        ))
        proc = None
        try:
            proc = await asyncio.shield(launch)
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout)
            if proc.returncode:
                raise HelmError("helm_command_failed")
            return stdout
        except (TimeoutError, OSError):
            raise HelmError("helm_command_failed") from None
        finally:
            # A cancellation during spawn must also drain the resulting child before lease release.
            if proc is None and not launch.cancelled():
                with suppress(OSError):
                    proc = await launch
            if proc is not None and proc.returncode is None:
                with suppress(ProcessLookupError):
                    proc.kill()
                await proc.communicate()

    async def release(self, chart):
        stdout = await self.run([
            "list", "--all", "--namespace", chart["namespace"], "--filter", f"^{chart['id']}$", "--output", "json",
        ], output=True)
        releases = json.loads(stdout)
        return next((item for item in releases if item["name"] == chart["id"]), None)

    async def ensure(self, chart, inputs):
        current = await self.release(chart)
        name = chart_name(chart)
        expected = f"{name}-{chart['version']}"
        if current is not None:
            if current["chart"] != expected:
                raise HelmError("helm_release_conflict")
            if current["status"] == "deployed":
                return
            if current["status"].startswith("pending-") or current["status"] == "uninstalling":
                # No upgrades to another version are admitted. Clear the interrupted release before repair.
                await self.remove(chart)
        with tempfile.TemporaryDirectory(dir=self.root) as unpack_dir:
            if chart["source"].startswith("oci://"):
                await self.run([
                    "pull", f"{chart['source']}@{chart['digest']}", "--version", chart["version"],
                    "--untar", "--untardir", unpack_dir,
                ])
                local = Path(unpack_dir) / name
                manifest = yaml.safe_load((local / "Chart.yaml").read_text())
            else:
                local = Path(unpack_dir) / f"{name}.tgz"
                await download_chart(chart["source"], chart["digest"], local)
                manifest = yaml.safe_load(await self.run(["show", "chart", str(local)], output=True))
            if (manifest["name"], manifest["version"]) != (name, chart["version"]):
                raise HelmError("chart_identity_mismatch")
            with self._private_file(yaml.safe_dump(chart_values(chart, inputs))) as values:
                await self.run([
                    "upgrade", "--install", chart["id"], str(local), "--namespace", chart["namespace"],
                    "--wait", "--wait-for-jobs", "--timeout", "3m", "--history-max", "2",
                ], mutation=True, timeout=200, values=values)
        current = await self.release(chart)
        if not current or current["status"] != "deployed" or current["chart"] != expected:
            raise HelmError("helm_release_not_deployed")

    async def remove(self, chart):
        current = await self.release(chart)
        if current is None:
            return
        name = chart_name(chart)
        if current["chart"] != f"{name}-{chart['version']}":
            raise HelmError("helm_release_conflict")
        await self.run([
            "uninstall", chart["id"], "--namespace", chart["namespace"], "--wait", "--cascade", "foreground",
            "--ignore-not-found", "--timeout", "3m",
        ], mutation=True, timeout=200)
        if await self.release(chart) is not None:
            raise HelmError("helm_release_not_removed")
