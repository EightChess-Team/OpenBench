"""OpenBench <-> GPUNNUE IPC bridge.

Connects to the GPUNNUE coordinator as the ``openbench`` peer of the
``openbench-gpunnue-ipc`` protocol:

* offers BulletFormat ``.binpack`` files found in ``binpack_dir``,
* receives ``net.propose`` candidates, stores them as OpenBench ``Network``s
  and creates an evaluation test (candidate vs. current default network),
* polls the test and sends back ``net.verdict`` (``accepted`` / ``bad_net``),
* answers ``binpack.request_newer`` with newer binpacks from local sources.

Run with::

    python manage.py gpunnue_bridge
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import queue
import re
import shutil
import sys
import time
import urllib.request
from typing import Any

import requests
from django.core.management.base import BaseCommand
from django.db import close_old_connections

from OpenBench.config import OPENBENCH_CONFIG
from OpenBench.models import (
    Book,
    Engine,
    EngineConfig,
    GpunnueBinpack,
    GpunnueRound,
    Network,
    Test,
)
from OpenBench.utils import TimeControl
from OpenSite.settings import MEDIA_ROOT, PROJECT_PATH


DEFAULT_CONFIG: dict[str, Any] = {
    "socket": "/tmp/gpunnue-ipc.sock",
    "http_url": "http://127.0.0.1:8082",
    "gpunnue_repo": "/home/hp/gpunnue",
    "binpack_dir": "Media/binpacks",
    "binpack_urls": [],
    "engine": "8Chess",
    "dev_repo": "https://github.com/EightChess-Team/8chess",
    "base_repo": "https://github.com/EightChess-Team/8chess",
    "dev_branch": "stable",
    "base_branch": "stable",
    "bench": 2908935,
    "author": "GPUNNUE",
    "book": "UHO_Lichess_4852_v1.epd",
    "time_control": "10.0+0.1",
    "options": "Threads=1 Hash=16",
    "workload_size": 16,
    "priority": 0,
    "throughput": 100,
    "test_mode": "SPRT",
    "elolower": 0.0,
    "eloupper": 2.0,
    "alpha": 0.05,
    "beta": 0.05,
    "max_games": 0,
    "auto_default": True,
    "poll_seconds": 5,
}


def load_gpunnue_config() -> dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    cfg.update(OPENBENCH_CONFIG.get("gpunnue", {}) or {})
    env_map = {
        "GPUNNUE_IPC_SOCKET": "socket",
        "GPUNNUE_SOCKET": "socket",
        "GPUNNUE_BINPACK_DIR": "binpack_dir",
        "GPUNNUE_HTTP_URL": "http_url",
        "GPUNNUE_ENGINE": "engine",
        "GPUNNUE_DEV_BRANCH": "dev_branch",
        "GPUNNUE_BASE_BRANCH": "base_branch",
        "GPUNNUE_BENCH": "bench",
        "GPUNNUE_REPO_PATH": "gpunnue_repo",
    }
    for env_key, cfg_key in env_map.items():
        if env_key in os.environ:
            value = os.environ[env_key]
            cfg[cfg_key] = int(value) if cfg_key in ("bench",) else value
    # Resolve relative paths against the OpenBench project directory
    if not os.path.isabs(cfg["binpack_dir"]):
        cfg["binpack_dir"] = os.path.join(PROJECT_PATH, cfg["binpack_dir"])
    return cfg


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


class GpunnueBridge:
    def __init__(self, cfg: dict[str, Any] | None = None, *, verbose: bool = True) -> None:
        self.cfg = cfg or load_gpunnue_config()
        self.verbose = verbose
        self._gpunnue_ready = False
        self.ipc = None  # gpunnue.ipc module
        self.bp = None  # gpunnue.binpack module
        self.client = None
        self.messages: "queue.Queue[dict[str, Any]]" = queue.Queue()

    # ------------------------------------------------------------------
    # Imports / connection
    # ------------------------------------------------------------------

    def _ensure_gpunnue_importable(self) -> None:
        if self._gpunnue_ready:
            return
        repo = self.cfg.get("gpunnue_repo") or "/home/hp/gpunnue"
        if repo and repo not in sys.path and os.path.isdir(repo):
            sys.path.insert(0, repo)
        try:
            from gpunnue import binpack as gp_binpack
            from gpunnue import ipc as gp_ipc
        except Exception as exc:  # pragma: no cover - misconfiguration
            raise RuntimeError(
                f"cannot import gpunnue package from {repo!r}: {exc}. "
                "Set gpunnue_repo in Config/config.json or install gpunnue."
            ) from exc
        self.bp = gp_binpack
        self.ipc = gp_ipc
        self._gpunnue_ready = True

    def _log(self, message: str) -> None:
        if self.verbose:
            self.stdout_write(f"[gpunnue-bridge] {message}")

    def stdout_write(self, message: str) -> None:
        print(message, flush=True)

    def connect(self) -> None:
        self._ensure_gpunnue_importable()
        sock = self.cfg["socket"]
        self.messages = queue.Queue()
        client = self.ipc.IPCClient(
            sock,
            client_id="openbench-bridge",
            role="openbench",
            metadata={"source": "openbench"},
            on_message=self.messages.put,
            timeout=10.0,
        ).connect()
        self.client = client
        self._log(f"connected to {sock}")
        self.offer_binpacks(force=True)

    def close(self) -> None:
        if self.client is not None:
            try:
                self.client.close()
            except Exception:
                pass
            self.client = None

    @property
    def connected(self) -> bool:
        return self.client is not None and not self.client._closed.is_set()

    # ------------------------------------------------------------------
    # Binpack offering
    # ------------------------------------------------------------------

    def _binpack_files(self) -> list[str]:
        directory = self.cfg["binpack_dir"]
        if not os.path.isdir(directory):
            return []
        files = []
        for name in sorted(os.listdir(directory)):
            if name.endswith(".binpack") and not name.startswith("."):
                path = os.path.join(directory, name)
                if os.path.isfile(path):
                    files.append(path)
        return files

    def _binpack_meta(self, path: str) -> dict[str, Any]:
        chunks = self.bp.scan_chunks(path)
        return {
            "name": os.path.basename(path),
            "path": os.path.abspath(path),
            "sha256": self.bp.file_sha256(path),
            "size": os.path.getsize(path),
            "chunks": len(chunks),
        }

    def _offer_binpack(self, path: str, *, source: dict[str, Any] | None = None) -> dict[str, Any] | None:
        meta = self._binpack_meta(path)
        mtime = os.path.getmtime(path)
        meta_source = dict(source or {})
        meta_source.update({"mtime": mtime, "filename": os.path.basename(path)})
        record, _created = GpunnueBinpack.objects.update_or_create(
            sha256=meta["sha256"],
            defaults={
                "name": meta["name"],
                "filename": os.path.basename(path),
                "size": meta["size"],
                "chunks": meta["chunks"],
                "active": True,
                "source": meta_source,
            },
        )
        if self.client is None:
            return None
        try:
            reply = self.client.request(
                "binpack.offer",
                name=meta["name"],
                path=meta["path"],
                sha256=meta["sha256"],
                size=meta["size"],
                chunks=meta["chunks"],
                source=meta_source,
                timeout=60.0,
            )
        except Exception as exc:
            self._log(f"binpack.offer {meta['name']} failed: {exc}")
            return None
        if reply.get("type") == "binpack.accepted":
            record.offered = True
            record.save(update_fields=["offered", "updated"])
            self._log(
                f"offered {meta['name']} ({meta['sha256'][:12]}, {meta['chunks']} chunks)"
            )
        else:
            self._log(f"binpack.offer {meta['name']} rejected: {reply}")
        return reply

    def offer_binpacks(
        self,
        *,
        force: bool = False,
        newer_than: float | None = None,
        exclude: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        exclude = exclude or set()
        offers: list[dict[str, Any]] = []
        for path in self._binpack_files():
            try:
                mtime = os.path.getmtime(path)
                size = os.path.getsize(path)
                if not force:
                    existing = GpunnueBinpack.objects.filter(
                        filename=os.path.basename(path), size=size, offered=True
                    ).first()
                    if existing is not None and existing.source.get("mtime") == mtime:
                        continue
                    if newer_than is not None and mtime < newer_than:
                        # Still offer a binpack never seen by OpenBench before
                        if existing is not None:
                            continue
                meta = self._binpack_meta(path)
                if meta["sha256"] in exclude and (newer_than is None or mtime < newer_than):
                    continue
                reply = self._offer_binpack(path)
                if reply and reply.get("type") == "binpack.accepted":
                    offers.append(meta)
            except Exception as exc:
                self._log(f"failed scanning {path}: {exc}")
        return offers

    def _fetch_binpack_urls(self, since: float | None = None) -> None:
        directory = self.cfg["binpack_dir"]
        os.makedirs(directory, exist_ok=True)
        for url in self.cfg.get("binpack_urls") or []:
            try:
                name = os.path.basename(url.split("?", 1)[0]) or "download.binpack"
                if not name.endswith(".binpack"):
                    name = name + ".binpack" if "." not in name else name
                target = os.path.join(directory, name)
                headers = {}
                if os.path.isfile(target):
                    mtime = os.path.getmtime(target)
                    if since is not None and mtime >= since:
                        continue
                    headers["If-Modified-Since"] = time.strftime(
                        "%a, %d %b %Y %H:%M:%S GMT", time.gmtime(mtime)
                    )
                req = urllib.request.Request(url, headers=headers)
                try:
                    with urllib.request.urlopen(req, timeout=60) as resp:
                        if resp.status == 304:
                            continue
                        tmp = target + ".tmp"
                        with open(tmp, "wb") as f:
                            while chunk := resp.read(1024 * 1024):
                                f.write(chunk)
                        os.replace(tmp, target)
                        self._log(f"fetched newer binpack from {url}")
                except Exception as exc:
                    self._log(f"fetching {url} failed: {exc}")
            except Exception as exc:
                self._log(f"invalid binpack url {url!r}: {exc}")

    def _on_request_newer(self, msg: dict[str, Any]) -> None:
        since = float(msg.get("since") or 0.0)
        current = set(msg.get("current_binpacks") or [])
        self._log(f"binpack.request_newer reason={msg.get('reason')} since={since}")
        self._fetch_binpack_urls(since=since)
        offers: list[dict[str, Any]] = []
        for path in self._binpack_files():
            try:
                meta = self._binpack_meta(path)
                mtime = os.path.getmtime(path)
                if meta["sha256"] in current and mtime <= since:
                    continue
                offers.append(
                    {
                        "name": meta["name"],
                        "path": meta["path"],
                        "sha256": meta["sha256"],
                        "size": meta["size"],
                        "chunks": meta["chunks"],
                        "source": {"reason": "newer", "mtime": mtime},
                    }
                )
            except Exception as exc:
                self._log(f"failed scanning {path}: {exc}")
        if not offers:
            self._log("no newer binpacks available in local sources")
        try:
            reply = self.client.request(
                "binpack.newer.reply", binpacks=offers, timeout=120.0
            )
            self._log(f"binpack.newer.reply -> {reply.get('type')}")
        except Exception as exc:
            self._log(f"binpack.newer.reply failed: {exc}")

    # ------------------------------------------------------------------
    # Candidate networks / tests
    # ------------------------------------------------------------------

    def _resolve_branch(self, repo: str, branch: str) -> dict[str, Any]:
        api = repo.replace("https://github.com/", "https://api.github.com/repos/").rstrip("/")
        response = requests.get(f"{api}/branches/{branch}", timeout=15)
        response.raise_for_status()
        data = response.json()
        commit = data["commit"]
        sha = commit["sha"]
        message = commit.get("commit", {}).get("message", "")
        bench = int(self.cfg.get("bench") or 0)
        if bench <= 0:
            matches = re.findall(r"(?:BENCH|NODES)[ :=]+([0-9,]+)", message, re.IGNORECASE)
            bench = int(matches[-1].replace(",", "")) if matches else 0
        return {
            "name": branch,
            "source": f"{api}/zipball/{sha}",
            "sha": sha,
            "bench": bench,
            "message": message,
        }

    def _ensure_network(self, msg: dict[str, Any]) -> tuple[Network, dict[str, Any]]:
        src = msg.get("path") or ""
        if not src or not os.path.isfile(src):
            raise ValueError(f"candidate network file not found: {src!r}")
        full_sha = sha256_file(src)
        if msg.get("sha256") and full_sha != msg["sha256"]:
            raise ValueError(f"candidate network sha mismatch: {full_sha} != {msg['sha256']}")
        size = os.path.getsize(src)
        if msg.get("size") and int(msg["size"]) != size:
            raise ValueError(f"candidate network size mismatch: {size} != {msg['size']}")
        sha8 = full_sha[:8].upper()
        engine = self.cfg["engine"]
        if not EngineConfig.objects.filter(name=engine).exists():
            raise ValueError(f"EngineConfig {engine!r} does not exist")

        os.makedirs(MEDIA_ROOT, exist_ok=True)
        dest = os.path.join(MEDIA_ROOT, sha8)
        if not (os.path.isfile(dest) and sha256_file(dest) == full_sha):
            tmp = dest + ".tmp"
            shutil.copyfile(src, tmp)
            os.replace(tmp, dest)

        network = Network.objects.filter(engine=engine, sha256=sha8).first()
        if network is None:
            base_name = f"gpunnue-r{msg.get('round', 0)}-{sha8}"[:64]
            name = base_name
            suffix = 1
            while Network.objects.filter(engine=engine, name=name).exists():
                suffix += 1
                name = f"{base_name}-{suffix}"[:64]
            network = Network.objects.create(
                sha256=sha8,
                name=name,
                engine=engine,
                author=self.cfg.get("author", "GPUNNUE"),
            )
            if network.build_compressed_copy():
                network.ob_compressed = True
                network.save(update_fields=["ob_compressed"])
        meta = {
            "full_sha256": full_sha,
            "sha8": sha8,
            "size": size,
            "source_path": src,
        }
        return network, meta

    def _create_test(self, network: Network, msg: dict[str, Any], meta: dict[str, Any]) -> Test:
        cfg = self.cfg
        engine_name = cfg["engine"]
        dev_info = self._resolve_branch(cfg["dev_repo"], cfg["dev_branch"])
        if (
            cfg["dev_repo"].rstrip("/") == cfg["base_repo"].rstrip("/")
            and cfg["dev_branch"] == cfg["base_branch"]
        ):
            base_info = dev_info
        else:
            base_info = self._resolve_branch(cfg["base_repo"], cfg["base_branch"])

        dev_engine = Engine.objects.create(
            name=dev_info["name"],
            source=dev_info["source"],
            sha=dev_info["sha"],
            bench=int(dev_info["bench"]),
        )
        if base_info is dev_info:
            base_engine = dev_engine
        else:
            base_engine = Engine.objects.create(
                name=base_info["name"],
                source=base_info["source"],
                sha=base_info["sha"],
                bench=int(base_info["bench"]),
            )

        default_net = (
            Network.objects.filter(engine=engine_name, default=True)
            .exclude(pk=network.pk)
            .first()
        )

        book_name = cfg.get("book") or ""
        if not Book.objects.filter(name=book_name, enabled=True).exists():
            first_book = Book.objects.filter(enabled=True).order_by("name").first()
            book_name = first_book.name if first_book else "NONE"

        t = Test()
        t.author = cfg.get("author", "GPUNNUE")
        t.book_name = book_name
        t.book_index = 1
        t.upload_pgns = "FALSE"
        t.info = f"GPUNNUE round {msg.get('round', 0)} candidate {network.sha256}"

        t.dev = dev_engine
        t.dev_repo = cfg["dev_repo"]
        t.dev_engine = engine_name
        t.dev_options = cfg.get("options", "Threads=1 Hash=16")
        t.dev_network = network.sha256
        t.dev_netname = network.name
        t.dev_time_control = TimeControl.parse(cfg.get("time_control", "10.0+0.1"))

        t.base = base_engine
        t.base_repo = cfg["base_repo"]
        t.base_engine = engine_name
        t.base_options = cfg.get("options", "Threads=1 Hash=16")
        t.base_network = default_net.sha256 if default_net else ""
        t.base_netname = default_net.name if default_net else ""
        t.base_time_control = TimeControl.parse(cfg.get("time_control", "10.0+0.1"))

        t.workload_size = int(cfg.get("workload_size", 16))
        t.priority = int(cfg.get("priority", 0))
        t.throughput = int(cfg.get("throughput", 100))
        t.scale_method = "BASE"
        t.scale_nps = 0
        t.isa_regex = "."
        t.uarch_regex = "."
        t.syzygy_wdl = "OPTIONAL"
        t.syzygy_adj = "OPTIONAL"
        t.win_adj = cfg.get("win_adj", "movecount=3 score=400")
        t.draw_adj = cfg.get("draw_adj", "movenumber=40 movecount=8 score=10")

        t.test_mode = cfg.get("test_mode", "SPRT")
        if t.test_mode == "SPRT":
            t.elolower = float(cfg.get("elolower", 0.0))
            t.eloupper = float(cfg.get("eloupper", 2.0))
            t.alpha = float(cfg.get("alpha", 0.05))
            t.beta = float(cfg.get("beta", 0.05))
            t.lowerllr = math.log(t.beta / (1.0 - t.alpha))
            t.upperllr = math.log((1.0 - t.beta) / t.alpha)
        elif t.test_mode == "GAMES":
            t.max_games = int(cfg.get("max_games", 1000))
        t.use_penta = True
        t.use_tri = False
        t.approved = True
        t.finished = False
        t.passed = False
        t.failed = False
        t.error = False
        t.save()
        return t

    def _fail_proposal(self, msg: dict[str, Any], reason: str) -> None:
        self._log(f"net.propose {msg.get('proposal_id')} failed: {reason}")
        GpunnueRound.objects.update_or_create(
            proposal_id=str(msg.get("proposal_id") or f"unknown-{time.time()}"),
            defaults={
                "round_number": int(msg.get("round") or 0),
                "full_sha256": str(msg.get("sha256") or ""),
                "size": int(msg.get("size") or 0),
                "arch": msg.get("arch") or {},
                "path": str(msg.get("path") or ""),
                "status": "error",
                "verdict_reason": reason[:1024],
            },
        )
        if self.client is not None and msg.get("proposal_id"):
            try:
                self.client.request(
                    "net.verdict",
                    proposal_id=msg["proposal_id"],
                    verdict="bad_net",
                    reason=reason[:1024],
                    source="bridge-error",
                    timeout=30.0,
                )
            except Exception as exc:
                self._log(f"could not relay bad_net verdict: {exc}")

    def _on_propose(self, msg: dict[str, Any]) -> None:
        proposal_id = str(msg.get("proposal_id") or "")
        try:
            network, meta = self._ensure_network(msg)
            test = self._create_test(network, msg, meta)
        except Exception as exc:
            self._fail_proposal(msg, str(exc))
            return
        GpunnueRound.objects.update_or_create(
            proposal_id=proposal_id,
            defaults={
                "round_number": int(msg.get("round") or 0),
                "full_sha256": meta["full_sha256"],
                "network_sha": network.sha256,
                "network_name": network.name,
                "size": meta["size"],
                "arch": msg.get("arch") or {},
                "path": meta["source_path"],
                "status": "evaluating",
                "test_id": test.id,
                "verdict_reason": "",
                "metrics": {},
            },
        )
        self._log(
            f"net.propose {proposal_id}: network {network.name} ({network.sha256}), test #{test.id}"
        )
        if self.client is not None:
            try:
                self.client.send(
                    self.ipc.make_message(
                        "net.propose.ack",
                        reply_to=msg["id"],
                        accepted=True,
                        network_sha=network.sha256,
                        network_name=network.name,
                        test_id=test.id,
                    )
                )
            except Exception:
                pass

    def _check_rounds(self) -> None:
        for record in GpunnueRound.objects.filter(status="evaluating"):
            test = Test.objects.filter(id=record.test_id).first()
            if test is None:
                record.status = "error"
                record.verdict_reason = "evaluation test disappeared"
                record.save(update_fields=["status", "verdict_reason", "updated"])
                continue
            if not (test.finished or test.error):
                continue
            passed = bool(test.passed and not test.failed and not test.error)
            verdict = "accepted" if passed else "bad_net"
            if test.error:
                reason = "engine error during evaluation"
            elif test.failed:
                reason = "evaluation test rejected candidate"
            elif test.finished and not test.passed:
                reason = "evaluation finished without passing"
            else:
                reason = f"SPRT passed with LLR {test.currentllr:.3f}"
            metrics = {
                "test_id": test.id,
                "games": test.games,
                "wins": test.wins,
                "losses": test.losses,
                "draws": test.draws,
                "llr": round(float(test.currentllr), 5),
                "elo": self._estimate_elo(test),
            }
            if self.client is None:
                continue
            try:
                self.client.request(
                    "net.verdict",
                    proposal_id=record.proposal_id,
                    verdict=verdict,
                    test_id=test.id,
                    reason=reason[:1024],
                    **{k: v for k, v in metrics.items() if k != "test_id"},
                    timeout=30.0,
                )
            except Exception as exc:
                self._log(f"sending net.verdict for {record.proposal_id} failed: {exc}")
                continue
            record.status = verdict
            record.verdict_reason = reason[:1024]
            record.metrics = metrics
            record.save(update_fields=["status", "verdict_reason", "metrics", "updated"])
            self._log(f"net.verdict {record.proposal_id}: {verdict} ({reason})")
            if verdict == "accepted" and self.cfg.get("auto_default", True):
                network = Network.objects.filter(
                    engine=self.cfg["engine"], sha256=record.network_sha
                ).first()
                if network:
                    Network.objects.filter(engine=network.engine, default=True).exclude(
                        pk=network.pk
                    ).update(default=False, was_default=True)
                    network.default = True
                    network.was_default = True
                    network.save()

    @staticmethod
    def _estimate_elo(test: Test) -> float:
        total = test.wins + test.losses + test.draws
        if total == 0:
            return 0.0
        score = (test.wins + 0.5 * test.draws) / total
        score = min(max(score, 0.001), 0.999)
        return round(-400.0 * math.log10(1.0 / score - 1.0), 2)

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    def _drain_messages(self) -> None:
        while True:
            try:
                msg = self.messages.get_nowait()
            except queue.Empty:
                break
            mtype = msg.get("type")
            if mtype == "net.propose":
                self._on_propose(msg)
            elif mtype == "binpack.request_newer":
                self._on_request_newer(msg)
            elif mtype in ("welcome", "pong", "net.propose.ack"):
                continue

    def tick(self) -> None:
        if not self.connected:
            self.close()
            self.connect()
        self._drain_messages()
        # Offer any newly appeared binpacks
        self.offer_binpacks()
        self._check_rounds()

    def run(self, *, once: bool = False) -> None:
        close_old_connections()
        while True:
            try:
                self.tick()
            except KeyboardInterrupt:
                raise
            except Exception as exc:
                self._log(f"tick error: {exc}")
                self.close()
                if once:
                    raise
                time.sleep(float(self.cfg.get("poll_seconds", 5)))
                continue
            if once:
                break
            # Sleep in small chunks so a wakeup/close is noticed promptly
            deadline = time.time() + float(self.cfg.get("poll_seconds", 5))
            while time.time() < deadline and self.connected:
                self._drain_messages()
                time.sleep(0.2)
        self.close()


class Command(BaseCommand):
    help = "Bridge OpenBench binpacks and network evaluations to GPUNNUE over openbench-gpunnue-ipc"

    def add_arguments(self, parser):
        parser.add_argument("--once", action="store_true", help="run a single bridge tick and exit")
        parser.add_argument("--config", default=None, help="JSON string overriding gpunnue config keys")
        parser.add_argument("--quiet", action="store_true")

    def handle(self, *args, **options):
        cfg = load_gpunnue_config()
        if options.get("config"):
            cfg.update(json.loads(options["config"]))
        bridge = GpunnueBridge(cfg, verbose=not options.get("quiet"))
        try:
            bridge.run(once=bool(options.get("once")))
        except KeyboardInterrupt:
            self.stdout.write("gpunnue bridge stopped")
        finally:
            bridge.close()
