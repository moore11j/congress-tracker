"""Offline only. No external DSNs, image pulls, port bindings, or existing databases."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import uuid

WORKER_REPOSITORY = "registry.fly.io/congress-tracker-api"
WORKER_REVISION = "c789f37ed93b40e4f9ecdf03d7f7d79310ac8e48"
IMAGE = f"{WORKER_REPOSITORY}:walnut-13f-{WORKER_REVISION}"
HERE = Path(__file__).resolve().parent
EXPECTED = {
    IMAGE: "sha256:dbdbc8deb4167f4fa101f41091d0d4797ad11123eedf89acae3e1df007b1163f",
    "postgres:17": "sha256:97fb53376be3e4fb1a8a61421daa69dcc3bf2fa39bda3259f5245f9a455af1a9",
}


def docker(*args, capture=True, secret=None):
    # Always use the local Docker Desktop engine on Windows.
    socket = "npipe:////./pipe/docker_engine" if os.name == "nt" else "unix:///var/run/docker.sock"
    return subprocess.run(["docker", "--host", socket, *args], check=True,
                          env={**os.environ, **({"POSTGRES_PASSWORD": secret} if secret else {})},
                          text=True, stdout=subprocess.PIPE if capture else None).stdout


def mount(path, target, writable=False):
    return ["--mount", f"type=bind,source={path.resolve(strict=True)},target=/{target}" +
            ("" if writable else ",readonly")]


class Offline:
    def __init__(self, out, inputs):
        self.out, self.inputs = out, inputs
        self.name = "w13f-" + uuid.uuid4().hex
        self.secret = secrets.token_hex(32)
        self.db = "shadow13f" if inputs is None else "isolated13f"

    def __enter__(self):
        for tag, image_id in EXPECTED.items():
            if docker("image", "inspect", tag, "--format", "{{.Id}}").strip() != image_id:
                raise RuntimeError("Unexpected cached image " + tag)
        self.id = docker("run", "--pull=never", "-d", "--rm", "--network=none",
                         "--name", self.name, "--cpus=1", "--memory=2304m", "--shm-size=256m",
                         "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=" + self.db, "postgres:17",
                         "-c", "shared_buffers=512MB", "-c", "jit=off", "-c", "max_wal_size=3GB",
                         "-c", "listen_addresses=127.0.0.1", secret=self.secret).strip()
        try:
            for _ in range(90):
                if _ >= 2 and subprocess_ready(self.id):
                    print("Ready", self.name, self.db, flush=True)
                    return self
                time.sleep(1)
            raise TimeoutError("Local database startup failed")
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *exc):
        if docker("inspect", "--format", "{{.Name}} {{.HostConfig.NetworkMode}}", self.id).strip() != "/" + self.name + " none":
            raise RuntimeError("Refusing cleanup of unrecognized database")
        docker("stop", "--time", "30", self.id)

    def cpu(self):
        return int(docker("exec", self.id, "cat", "/sys/fs/cgroup/cpu.stat").split()[1])/1e6

    def stage(self, step, *args, inputs=()):
        start, cpu = time.monotonic(), self.cpu()
        paths = [item for path, name in inputs for item in mount(path, name)]
        if step == "seed":
            for name, path in zip(("originals.gz", "order.json", "union.db"), self.inputs, strict=True):
                paths.extend(mount(path, name))
        docker("run", "--pull=never", "--rm", "--network=container:" + self.id, "--cpus=2",
               "--memory=4096m", "--cap-drop=ALL", "--security-opt=no-new-privileges",
               "-e", "POSTGRES_PASSWORD", "-e", "PYTHONPATH=/app", "-e", "DATABASE_URL=sqlite://",
               "-e", "FMP_PROVIDER_DISABLED=1", "-e", "COMBINED_SCHEDULER_ENABLED=false",
               *mount(HERE, "lab"), *mount(self.out, "out", True), *paths, "--entrypoint", "python",
               IMAGE, "-Bu", "/lab/" + step + ".py", *args, capture=False, secret=self.secret)
        result = dict(stage=step, seconds=round(time.monotonic()-start, 3), pg_cpu=round(self.cpu()-cpu, 3))
        print(result, flush=True)
        with (self.out/"metrics.jsonl").open("a") as f:
            print(json.dumps(result), file=f)


def subprocess_ready(container):
    try:
        docker("exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres")
        return True
    except subprocess.CalledProcessError:
        return False


def main():
    p = argparse.ArgumentParser()
    modes = p.add_subparsers(dest="mode", required=True)
    archive = modes.add_parser("archive")
    for name in ("originals", "order", "union", "out"):
        archive.add_argument(name, type=Path)
    modes.add_parser("parity").add_argument("out", type=Path)
    args = p.parse_args()
    args.out.mkdir(exist_ok=False)
    if args.mode == "parity":
        with Offline(args.out, ()) as processor:
            processor.stage("checks")
            processor.stage("parity")
            processor.stage("export")
        with Offline(args.out, None) as shadow:
            shadow.stage("receive", (args.out/"manifest.sha256").read_text().strip())
        with Offline(args.out, None) as shadow:
            shadow.stage("negative")
        return
    with Offline(args.out, (args.originals, args.order, args.union)) as processor:
        processor.stage("seed")
        processor.stage("drain")
        processor.stage("export")
    root = (args.out/"manifest.sha256").read_text().strip()
    with Offline(args.out, None) as shadow:
        shadow.stage("receive", root)


if __name__ == "__main__":
    main()
