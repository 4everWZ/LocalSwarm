"""Prepare and inspect detached, service-owned integration candidates."""
from __future__ import annotations

from contextlib import suppress
import os
from pathlib import Path
import re
import subprocess


class Integration:
    def __init__(self, engine):
        self.engine = engine
        self.repo = engine.repo_path
        self.root = engine.db_path.with_suffix(".candidates")

    def _git(self, path, *args):
        return self.engine._git(path, *args)

    def _ancestor(self, older, newer):
        self._git(self.repo, "merge-base", "--is-ancestor", older, newer)

    def _range(self, base, revision):
        return self._git(self.repo, "rev-list", "--reverse", f"{base}..{revision}").splitlines()

    def _paths(self, older, newer):
        return set(filter(None, self._git(
            self.repo, "diff", "--name-only", "-z", "--no-renames", older, newer, "--",
        ).split("\0")))

    def _commit_paths(self, commit, *, linear):
        parents = self._git(self.repo, "rev-list", "--parents", "-n", "1", commit).split()[1:]
        if not parents or (linear and len(parents) != 1):
            raise ValueError("worker history must be linear")
        return self._paths(parents[0], commit)

    def validate(self, base, revision, allowed_paths):
        if base == revision:
            raise ValueError("nothing to merge")
        self._ancestor(base, revision)
        commits = self._range(base, revision)
        paths = set()
        for commit in commits:
            paths.update(self._commit_paths(commit, linear=True))
        denied = sorted(path for path in paths if not self.engine._allowed(path, allowed_paths))
        if denied:
            raise ValueError(f"paths outside worker scope: {denied!r}")
        return commits, sorted(paths)

    def preview(self, worker, base, revision, allowed_paths):
        _, paths = self.validate(base, revision, allowed_paths)
        stat = self._git(self.repo, "diff", "--no-ext-diff", "--stat", base, revision, "--").rstrip()
        return dict(worker=worker, base_revision=base, revision=revision, paths=paths, stat=stat)

    def fast_forward(self, base, revision):
        if any(not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha) for sha in (base, revision)):
            raise ValueError("fast-forward requires exact Git revisions")
        self._ancestor(base, revision)
        gitdir = Path(self._git(self.repo, "rev-parse", "--path-format=absolute", "--git-dir").strip())
        argv = ["git", "-C", str(self.repo), "-c", f"core.hooksPath={os.devnull}",
                "update-ref", "-m", "LocalSwarm: fast-forward", "--stdin"]
        with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as transaction:
            try:
                # Prepare checks the approved old SHA and locks HEAD and its target
                # branch before read-tree makes any changes to the local checkout.
                transaction.stdin.write(f"start\nupdate HEAD {revision} {base}\nupdate ORIG_HEAD {base}\nprepare\n".encode("ascii"))
                transaction.stdin.flush()
                if transaction.stdout.readline() != b"start: ok\n" or transaction.stdout.readline() != b"prepare: ok\n":
                    raise ValueError("target base changed or Git references are locked")
                if any((gitdir / marker).exists() for marker in (
                    "MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply", "sequencer",
                )):
                    raise ValueError("another Git operation is in progress in the target checkout")
                if self._git(self.repo, "status", "--porcelain"):
                    raise ValueError("target worktree is not clean")
                try:
                    self._git(self.repo, "read-tree", "-m", "-u", base, revision)
                    transaction.stdin.write(b"commit\n")
                    transaction.stdin.flush()
                    if transaction.stdout.readline() != b"commit: ok\n":
                        raise RuntimeError("Git could not commit the approved fast-forward")
                except (KeyboardInterrupt, OSError, RuntimeError):
                    with suppress(OSError):
                        transaction.stdin.close()
                    transaction.wait()
                    # Reverse only a fully applied candidate index on the unchanged base.
                    # The two-tree operation refuses to overwrite intervening local edits.
                    with suppress(OSError, RuntimeError):
                        if self._git(self.repo, "rev-parse", "HEAD").strip() == base:
                            self._git(self.repo, "diff", "--cached", "--quiet", revision, "--")
                            self._git(self.repo, "read-tree", "-m", "-u", revision, base)
                    raise
            finally:
                with suppress(OSError):
                    transaction.stdin.close()  # EOF aborts an uncommitted ref transaction.

    def original(self, member, revision):
        if member["active"]:
            raise ValueError("worker is still active")
        self.engine.ensure_worktree(member)
        path = member["repo_path"]
        if self._git(path, "rev-parse", "HEAD").strip() != revision:
            raise ValueError("worker changed its reported revision")
        if self._git(path, "status", "--porcelain", "--untracked-files=all"):
            raise ValueError("worker tree has modified or untracked files")
        return member["base_revision"]

    def _disjoint(self, source_base, target, source_paths):
        try:
            self._ancestor(source_base, target)
        except RuntimeError as exc:
            raise ValueError("original base is not an ancestor of the target") from exc
        added_paths = set()
        for commit in self._range(source_base, target):
            added_paths.update(self._commit_paths(commit, linear=False))
        case_key = str.casefold if os.name == "nt" else str
        target_paths = {case_key(path) for path in added_paths}
        prefixes = {prefix for path in target_paths for prefix in self._parents(path)}
        overlap = sorted(
            path for path in source_paths
            if (case_key(path) in target_paths or case_key(path) in prefixes
                or any(prefix in target_paths for prefix in self._parents(case_key(path))))
        )
        if overlap:
            raise ValueError("target changed paths also changed by the worker: " + ", ".join(overlap))

    @staticmethod
    def _parents(path):
        parts = path.split("/")
        return ("/".join(parts[:length]) for length in range(1, len(parts)))

    def _check_location(self, location):
        if (location.is_symlink() or location.resolve() != location
                or location.parent.is_symlink() or location.parent.resolve() != location.parent):
            raise ValueError("candidate worktree location is not owned by this service")
        if not location.exists():
            return
        toplevel = Path(self._git(location, "rev-parse", "--show-toplevel").strip()).resolve()
        common = Path(self._git(location, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()).resolve()
        expected = Path(self._git(self.repo, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()).resolve()
        if toplevel != location or common != expected:
            raise ValueError("candidate worktree location is occupied")

    def pinned(self, reference):
        try:
            return self._git(self.repo, "rev-parse", "--verify", reference).strip()
        except RuntimeError:
            return None

    def _location(self, reference):
        return self.root / reference.rsplit("/", 1)[-1]

    def clean_scratch(self, reference):
        location = self._location(reference)
        self._check_location(location)
        if location.exists():
            # Git records the ownership lock with the worktree registration.
            # A coincidental path in the same repo is not ours to remove.
            listed = self._git(self.repo, "worktree", "list", "--porcelain", "-z")
            marker = "locked " + reference
            owned = any(
                fields[0].startswith("worktree ") and Path(fields[0][9:]).resolve() == location and marker in fields
                for fields in (record.split("\0") for record in listed.split("\0\0"))
            )
            if not owned:
                raise ValueError("candidate worktree location lacks its service ownership lock")
            self._git(self.repo, "worktree", "remove", "--force", "--force", str(location))

    def prepare(self, job, member):
        source, base, target = (job[key] for key in ("source", "source_base", "base"))
        commits, paths = self.validate(base, source, member["allowed_paths"])
        self._disjoint(base, target, paths)
        reference = job["ref"]
        location = self._location(reference)
        self.clean_scratch(reference)
        revision = self.pinned(reference)
        if revision is not None:
            self.validate(target, revision, member["allowed_paths"])
            return revision
        self.root.mkdir(exist_ok=True)
        self._git(self.repo, "worktree", "add", "--lock", "--reason", reference, "--detach", str(location), target)
        try:
            for commit in commits:
                try:
                    self._git(location, "-c", "user.name=LocalSwarm",
                              "-c", "user.email=swarm@users.noreply.github.com",
                              "-c", "commit.gpgSign=false", "-c", "rerere.enabled=false",
                              "cherry-pick", "--keep-redundant-commits", commit)
                except RuntimeError as exc:
                    raise ValueError("Git could not apply the original commits on the current target") from exc
            revision = self._git(location, "rev-parse", "HEAD").strip()
            self.validate(target, revision, member["allowed_paths"])
            zeros = "0" * len(revision)
            self._git(self.repo, "update-ref", reference, revision, zeros)
            return revision
        finally:
            self.clean_scratch(reference)
