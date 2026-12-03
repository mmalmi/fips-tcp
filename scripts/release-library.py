#!/usr/bin/env python3
"""Publish an exact library checkout with private, bounded release receipts.

See the repository README. This does not compile or replace consumer testing.
The plan supplies existing destinations and local paths; none are embedded here.
"""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tarfile
import tempfile
import time
import tomllib
from urllib.parse import urlsplit
import urllib.error
import urllib.request

HELPER_SHA256 = "8b1556d6ee6de70665107ac9b4e6b17bfa02b2418e4c7963975ba85c6f5215bf"
# Preinstalled git-remote-htree built from hashtree commit pinned below
# (aarch64-apple-darwin, with POST /list/<pubkey>/check owner verification).
HELPER_SOURCE_COMMIT = "3de321b4fa5b6f83b7a43252a22b44d7957da9bd"
TOOLCHAIN = "1.99.0"
CRATE_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
VERSION_RE = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$")
TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$")
REMOTE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, message="Release verification failed"):
    if not condition:
        raise RuntimeError(message)


class Release:
    def __init__(self, plan, output, mode):
        self.plan, self.out, self.mode = plan, output, mode
        self.root = Path(plan["root"]).resolve()
        self.workspace = (self.root / plan["workspace"]).resolve()
        require(self.workspace.is_relative_to(self.root), "Workspace escapes repository root")
        self.start = time.monotonic()
        self.phases = []
        self.interrupted = False
        self.initial = self.minimum = self.free()
        self.env = dict(os.environ, RUSTUP_TOOLCHAIN=TOOLCHAIN,
                        CARGO_TARGET_DIR=plan["target"], CARGO_BUILD_JOBS="1",
                        CARGO_INCREMENTAL="0", RUSTC_WRAPPER="")
        self.git = shutil.which("git", path=self.env.get("PATH"))
        require(self.git, "git executable not found")
        self.out.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.receipt = self.out / (mode + "-closure.json")
        require(not self.receipt.exists(), "Inspect the existing attempt before continuing")
        for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, self.interrupt)
        require(re.fullmatch(r"[0-9a-f]{40}", plan["head"]), "Invalid commit SHA")
        if "crate" in plan:
            require(CRATE_RE.fullmatch(plan["crate"]), "Invalid crate name")
        if "version" in plan:
            require(VERSION_RE.fullmatch(plan["version"]), "Invalid crate version")
        if "tag" in plan:
            tag = plan["tag"]
            require(TAG_RE.fullmatch(tag) and ".." not in tag and not tag.endswith("/"), "Invalid git tag")
        if "source" in plan and "remote" in plan["source"]:
            require(REMOTE_RE.fullmatch(plan["source"]["remote"]), "Invalid git remote name")
        require(self.initial >= plan["entry_bytes"], "Free-space entry gate")

    def interrupt(self, _signal, _frame):
        self.interrupted = True

    def free(self):
        fs = os.statvfs(self.root)
        return fs.f_bavail * fs.f_frsize

    def save(self, name, value):
        (self.out / (name + ".json")).write_text(json.dumps(value, indent=2) + "\n")

    def guard(self):
        available = self.free()
        self.minimum = min(self.minimum, available)
        require(not self.interrupted, "Interrupted")
        require(time.monotonic() - self.start < self.plan["seconds"], "Time budget")
        require(available >= self.plan["floor_bytes"], "Protected free-space floor")
        require(self.initial - available <= self.plan["growth_bytes"], "Space growth budget")

    @staticmethod
    def exists(group):
        try:
            os.killpg(group, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            # macOS reports EPERM while an exited member is still being reaped.
            return True

    def run(self, name, args, cwd=None, env=None):
        self.guard()
        row = {"name": name, "command": args, "started": time.monotonic() - self.start}
        process = None
        logpath = self.out / (self.mode + "-" + name + ".log")
        try:
            with logpath.open("xb") as log:
                process = subprocess.Popen(args, cwd=cwd or self.root, env=env or self.env,
                                           stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                row["group"] = process.pid
                self.save(self.mode + "-current", row)
                while process.poll() is None:
                    self.guard()
                    require(time.monotonic() - self.start - row["started"] < self.plan["phase_seconds"], "Phase budget")
                    time.sleep(.2)
        finally:
            if process is not None:
                for sig, grace in ((signal.SIGTERM, 5), (signal.SIGKILL, 2)):
                    process.poll()
                    if not self.exists(process.pid):
                        break
                    try:
                        os.killpg(process.pid, sig)
                    except ProcessLookupError:
                        break
                    except PermissionError:
                        pass
                    until = time.monotonic() + grace
                    while self.exists(process.pid) and time.monotonic() < until:
                        process.poll()
                        time.sleep(.05)
                process.wait(timeout=2)
                row.update(exit_code=process.returncode, reaped=not self.exists(process.pid))
            row["ended"] = time.monotonic() - self.start
            self.phases.append(row)
            self.save(self.mode + "-phases", self.phases)
        require(row.get("exit_code") == 0 and row.get("reaped"), name + " failed; inspect its log")
        return logpath.read_text()

    def clean(self, label):
        require(self.run(label + "-head", [self.git, "rev-parse", "HEAD"]).strip() == self.plan["head"], "HEAD mismatch")
        require(not self.run(label + "-status", [self.git, "status", "--porcelain"]).strip(), "Dirty source")

    def helper(self):
        directory = Path(self.plan["helper_directory"])
        helper_bytes = (directory / "git-remote-htree").read_bytes()
        require(sha(helper_bytes) == HELPER_SHA256, "Helper checksum mismatch")
        # Copy the verified binary into a private directory so helper_directory
        # cannot shadow git or change between hash check and execution.
        isolated = Path(tempfile.mkdtemp(prefix=self.mode + "-helper-", dir=self.out))
        os.chmod(isolated, 0o700)
        staged = isolated / "git-remote-htree"
        staged.write_bytes(helper_bytes)
        os.chmod(staged, 0o700)
        return dict(self.env, PATH=str(isolated) + os.pathsep + self.env["PATH"],
                    HTREE_PREFER_LOCAL_DAEMON="false", HTREE_LOCAL_DAEMON_ONLY="false", NOSTR_PREFER_LOCAL="0")

    @staticmethod
    def refs(text):
        return {line.split()[1]: line.split()[0] for line in text.splitlines()
                if len(line.split()) == 2 and (line.split()[1] == "HEAD" or line.split()[1].startswith("refs/"))}

    def source(self):
        self.clean("before")
        env = self.helper()
        source = self.plan["source"]
        configured = self.run("remote", [self.git, "remote", "get-url", "--", source["remote"]]).strip()
        require(configured == source["existing_url"], "Remote URL mismatch")
        public, existing = urlsplit(source["public_url"]), urlsplit(configured)
        require(public.scheme == existing.scheme == "htree", "Expected htree remote scheme")
        require(re.fullmatch(r"npub1[023456789acdefghjklmnpqrstuvwxyz]{58}", public.netloc), "Invalid public npub")
        require(public.path == existing.path and not any((public.query, public.fragment, existing.query, existing.fragment)), "Remote path mismatch")
        before = self.refs(self.run("public-before", [self.git, "ls-remote", "--", source["public_url"]], env=env))
        alias = self.refs(self.run("alias-before", [self.git, "ls-remote", "--", source["remote"]], env=env))
        require(before and alias == before, "Existing source ownership differs")
        ref = "refs/tags/haps-source/" + self.plan["head"]
        require(ref not in before or before[ref] == self.plan["head"], "Immutable source ref conflict")
        self.run("push", [self.git, "-c", "push.followTags=false", "push", "--", source["remote"], self.plan["head"] + ":" + ref], env=env)
        after = self.refs(self.run("public-after", [self.git, "ls-remote", "--", source["public_url"]], env=env))
        require(after.get(ref) == self.plan["head"] and all(after.get(k) == v for k, v in before.items()), "Remote readback mismatch")
        cold = Path(tempfile.mkdtemp(prefix="cold-source-", dir=self.out))
        cold_env = {k: v for k, v in env.items() if not k.startswith(("HTREE_", "GIT_", "NOSTR_"))}
        cold_env.update(HTREE_CONFIG_DIR=str(cold / "config"), HTREE_DATA_DIR=str(cold / "data"),
                        HTREE_PREFER_LOCAL_DAEMON="false", HTREE_LOCAL_DAEMON_ONLY="false", NOSTR_PREFER_LOCAL="0",
                        GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0")
        repo = cold / "repo.git"
        git = [self.git, "-c", "protocol.ext.allow=never", "-C", str(repo)]
        self.run("init", [self.git, "init", "--bare", "--", str(repo)], env=cold_env)
        self.run("fetch", [*git, "fetch", "--no-tags", "--no-write-fetch-head", "--", source["public_url"], ref + ":" + ref], env=cold_env)
        require(self.run("revision", [*git, "rev-parse", "--verify", "--end-of-options", ref + "^{commit}"], env=cold_env).strip() == self.plan["head"], "Cold fetch commit mismatch")
        require(self.run("shallow", [*git, "rev-parse", "--is-shallow-repository"], env=cold_env).strip() == "false", "Cold fetch is shallow")
        require(not (repo / "objects/info/alternates").exists(), "Unexpected git alternates")
        objects = self.run("objects", [*git, "rev-list", "--objects", "--missing=error", self.plan["head"], "--"], env=cold_env)
        require(objects.strip(), "Empty object manifest")
        self.run("fsck", [*git, "fsck", "--full", "--strict", "--no-reflogs", self.plan["head"]], env=cold_env)
        self.clean("after")
        return {"head": self.plan["head"], "immutable_ref": ref, "helper_sha256": HELPER_SHA256,
                "nonshallow": True, "empty_cache": True, "local_daemon": False, "strict_fsck": True,
                "object_count": len(objects.splitlines()), "object_manifest_sha256": sha(objects.encode())}

    def request(self, url, missing=False):
        self.guard()
        require(urlsplit(url).scheme == "https", "Registry requests require https")
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "library-release-verification"})
            with urllib.request.urlopen(request, timeout=20) as response:
                data = response.read(25 * 1024 * 1024 + 1)
                require(len(data) <= 25 * 1024 * 1024, "Response exceeds 25 MiB cap")
                self.guard()
                return data
        except urllib.error.HTTPError as error:
            if missing and error.code == 404:
                return None
            raise

    def package(self):
        self.clean("before")
        source = json.loads(Path(self.plan["source_receipt"]).read_text())
        require(source["passed"] and source["result"]["head"] == self.plan["head"], "Source receipt mismatch")
        require(source["result"]["empty_cache"] and source["result"]["strict_fsck"], "Source receipt incomplete")
        name, version = self.plan["crate"], self.plan["version"]
        crate_rel = Path(self.plan["crate_path"])
        require(not crate_rel.is_absolute() and ".." not in crate_rel.parts, "Invalid crate_path")
        crate_root = (self.root / crate_rel).resolve()
        require(crate_root.is_relative_to(self.root), "crate_path escapes repository root")
        api = "https://crates.io/api/v1/crates/" + name + "/" + version
        require(self.request(api, missing=True) is None, "Version exists; verify existing upload before continuing")
        output = self.run("package", ["cargo", "+" + TOOLCHAIN, "package", "--locked", "--no-verify", "-p", name], cwd=self.workspace)
        require("Compiling " not in output, "Unexpected compilation during packaging")
        path = Path(self.plan["target"]) / "package" / (name + "-" + version + ".crate")
        archive = path.read_bytes()
        prefix = name + "-" + version + "/"
        verified, seen = [], set()
        with tarfile.open(fileobj=io.BytesIO(archive)) as packed:
            vcs = json.load(packed.extractfile(prefix + ".cargo_vcs_info.json"))
            require(vcs["git"]["sha1"] == self.plan["head"] and not vcs["git"].get("dirty", False), "VCS metadata mismatch")
            require(vcs["path_in_vcs"] == self.plan["crate_path"], "VCS crate path mismatch")
            manifest = tomllib.loads(packed.extractfile(prefix + "Cargo.toml").read().decode())
            require(manifest["package"]["name"] == name and manifest["package"]["version"] == version, "Manifest package mismatch")
            require("patch" not in manifest and "replace" not in manifest, "Unexpected patch/replace in manifest")
            for dependency, requirement in self.plan.get("dependency_requirements", {}).items():
                require(manifest["dependencies"][dependency]["version"] == requirement, "Dependency version mismatch: " + dependency)
            workspace_lock = tomllib.loads((self.workspace / "Cargo.lock").read_text())["package"]
            expected = {(p["name"], p["version"]): p.get("checksum") for p in workspace_lock}
            package_lock = tomllib.loads(packed.extractfile(prefix + "Cargo.lock").read().decode())["package"]
            for package in package_lock:
                key = (package["name"], package["version"])
                require(key in expected, "Unpinned package: " + str(key))
                if expected[key] is not None:
                    require(expected[key] == package.get("checksum"), "Checksum mismatch: " + str(key))
                pinned = self.plan.get("registry_checksums", {}).get(package["name"] + "@" + package["version"])
                if pinned is not None:
                    require(package.get("checksum") == pinned, "Pinned checksum mismatch: " + str(key))
            for member in packed.getmembers():
                require(member.name.startswith(prefix) and member.name not in seen, "Unexpected archive member: " + member.name)
                seen.add(member.name)
                relative = member.name[len(prefix):]
                require(not Path(relative).is_absolute() and ".." not in Path(relative).parts, "Unsafe archive path: " + relative)
                require(member.isfile(), "Unexpected package entry type")
                if relative in ("Cargo.toml", "Cargo.lock", ".cargo_vcs_info.json"):
                    continue
                source_path = crate_root / ("Cargo.toml" if relative == "Cargo.toml.orig" else relative)
                require(not source_path.is_symlink(), "Unexpected symlink in crate source: " + relative)
                resolved_source = source_path.resolve()
                require(resolved_source.is_relative_to(crate_root), "Source file escapes crate root: " + relative)
                require(resolved_source.is_file() and resolved_source.read_bytes() == packed.extractfile(member).read(), "Source content mismatch: " + relative)
                require(bool(resolved_source.stat().st_mode & 0o111) == bool(member.mode & 0o111), "Mode mismatch: " + relative)
                verified.append(relative)
        require(verified, "No source files verified")
        proof = {"name": name, "version": version, "head": self.plan["head"], "sha256": sha(archive),
                 "bytes": len(archive), "source_files": verified, "locked_packages": len(package_lock)}
        (self.out / path.name).write_bytes(archive)
        self.save("package-proof", proof)
        self.clean("publish")
        output = self.run("publish", ["cargo", "+" + TOOLCHAIN, "publish", "--locked", "--no-verify", "-p", name], cwd=self.workspace)
        require("Compiling " not in output and sha(path.read_bytes()) == proof["sha256"], "Archive changed during publish")
        metadata = None
        for delay in (0, 2, 4, 8, 16):
            if delay:
                time.sleep(delay)
            raw = self.request(api, missing=True)
            if raw is not None:
                metadata = json.loads(raw)["version"]
                break
        require(metadata is not None, "Visibility pending; verify instead of republishing")
        require(metadata["checksum"] == proof["sha256"] and not metadata["yanked"], "Published metadata mismatch")
        remote = self.request("https://static.crates.io/crates/" + name + "/" + path.name)
        require(remote == archive, "Published archive bytes mismatch")
        self.clean("after")
        return dict(proof, registry_byte_equal=True, yanked=False)

    def refs_release(self):
        self.clean("before")
        package = json.loads(Path(self.plan["package_receipt"]).read_text())
        require(package["passed"] and package["result"]["head"] == self.plan["head"], "Package receipt mismatch")
        tag = self.plan["tag"]
        tag_ref = "refs/tags/" + tag
        existing = self.run("local-tag", [self.git, "for-each-ref", "--format=%(objectname)", "--", tag_ref]).strip()
        if not existing:
            self.run("tag", [self.git, "tag", "-a", "-m", "Release " + self.plan["crate"] + " " + self.plan["version"], "--", tag, self.plan["head"]])
        require(self.run("peel", [self.git, "rev-parse", "--verify", "--end-of-options", tag_ref + "^{commit}"]).strip() == self.plan["head"], "Tag commit mismatch")
        env = self.helper()
        refs = [tag_ref + ":" + tag_ref]
        if self.plan.get("push_master"):
            require(self.run("branch", [self.git, "branch", "--show-current"]).strip() == "master", "Expected master branch")
            refs.append("refs/heads/master:refs/heads/master")
        self.run("push", [self.git, "-c", "push.followTags=false", "push", "--", "origin", *refs], env=env)
        observed = self.refs(self.run("readback", [self.git, "ls-remote", "--", "origin", tag_ref, "refs/heads/master"], env=env))
        require(observed.get(tag_ref) == self.run("tag-object", [self.git, "rev-parse", "--verify", "--end-of-options", tag_ref]).strip(), "Remote tag mismatch")
        if self.plan.get("push_master"):
            require(observed.get("refs/heads/master") == self.plan["head"], "Remote master mismatch")
        self.clean("after")
        return {"head": self.plan["head"], "refs": observed}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("source", "package", "refs"))
    parser.add_argument("plan", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    plan_bytes = args.plan.read_bytes()
    release = Release(json.loads(plan_bytes), args.output.resolve(), args.mode)
    result, failure = None, None
    try:
        result = {"source": release.source, "package": release.package, "refs": release.refs_release}[args.mode]()
    except Exception as error:
        failure = str(error)
    receipt = {"passed": failure is None, "failure": failure, "result": result,
               "plan_sha256": sha(plan_bytes), "script_sha256": sha(Path(__file__).read_bytes()),
               "elapsed_seconds": time.monotonic() - release.start, "initial_free_bytes": release.initial,
               "minimum_free_bytes": release.minimum, "final_free_bytes": release.free(), "phases": release.phases}
    release.save(args.mode + "-closure", receipt)
    print(json.dumps({"passed": receipt["passed"], "failure": failure, "receipt": str(release.receipt)}), flush=True)
    return 0 if receipt["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
