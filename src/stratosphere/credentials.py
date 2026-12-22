"""Local credential storage with transactional generation checking and symlink-safe file handling.

Security model (STS-R15-018):
- Encrypts stored credentials with Fernet and enforces restrictive permissions (0700 dir, 0600 files),
  symlink rejection (O_NOFOLLOW), and current-UID ownership checks.
- IMPORTANT LIMITATION: When using the default local `master.key` file stored alongside `credentials.enc`
  under the same OS user account, encryption protects against accidental plaintext exposure and other
  OS users, NOT against a fully compromised local user account. When an OS keyring backend is available
  and configured (`STRATOSPHERE_USE_KEYRING=1`), the master key can be stored in the OS keyring instead.
"""

from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
from typing import Any, Callable, Optional

from cryptography.fernet import Fernet


class CredentialGenerationConflictError(RuntimeError):
    """Raised when a compare-and-swap credential write observes a stale generation."""


class CredentialStore:
    def __init__(self, store_dir: Optional[Path] = None):
        if store_dir is not None:
            self.store_dir = Path(store_dir)
        else:
            env_state = os.environ.get("STRATOSPHERE_STATE_DIR", "").strip()
            self.store_dir = (Path(env_state) / "secrets") if env_state else (Path.home() / ".stratosphere" / "secrets")
        if self.store_dir.is_symlink():
            raise PermissionError(f"Refusing to use symlinked credential store directory: {self.store_dir}")
        self.store_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.store_dir, 0o700)
        self._verify_owner(self.store_dir)
        self.key_file = self.store_dir / "master.key"
        self.store_file = self.store_dir / "credentials.enc"
        self._fernet = Fernet(self._load_or_create_key())

    @staticmethod
    def _verify_owner(path: Path) -> None:
        if path.is_symlink():
            raise PermissionError(f"Refusing symlinked credential path: {path}")
        if path.exists():
            st = os.lstat(path)
            if st.st_uid != os.getuid():
                raise PermissionError(f"Credential path {path} is owned by uid {st.st_uid}, expected {os.getuid()}")

    def _try_keyring_key(self) -> Optional[bytes]:
        if os.environ.get("STRATOSPHERE_USE_KEYRING", "").strip() not in ("1", "true", "yes"):
            return None
        try:
            import keyring  # type: ignore[import-not-found]

            service = f"stratosphere:{self.store_dir.resolve()}"
            val = keyring.get_password(service, "master_key")
            if val:
                return val.encode("ascii")
            key = Fernet.generate_key()
            keyring.set_password(service, "master_key", key.decode("ascii"))
            return key
        except Exception:
            return None

    def _load_or_create_key(self) -> bytes:
        kr_key = self._try_keyring_key()
        if kr_key is not None:
            return kr_key
        fd = self._lock()
        try:
            if self.key_file.exists() or self.key_file.is_symlink():
                self._verify_owner(self.key_file)
                os.chmod(self.key_file, 0o600)
                kfd = os.open(str(self.key_file), os.O_RDONLY | os.O_NOFOLLOW)
                try:
                    return os.read(kfd, 4096).strip()
                finally:
                    os.close(kfd)
            tmp = self.key_file.with_suffix(".keytmp")
            if tmp.is_symlink():
                tmp.unlink()
            kfd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            try:
                key = Fernet.generate_key()
                os.write(kfd, key)
                os.fsync(kfd)
            finally:
                os.close(kfd)
            os.replace(tmp, self.key_file)
            os.chmod(self.key_file, 0o600)
            return key
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _lock(self) -> int:
        lock_path = self.store_dir / ".lock"
        if lock_path.is_symlink():
            raise PermissionError(f"Refusing symlinked lock path: {lock_path}")
        fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        return fd

    def _read_unlocked(self) -> dict[str, Any]:
        if not self.store_file.exists() and not self.store_file.is_symlink():
            return {}
        self._verify_owner(self.store_file)
        rfd = os.open(str(self.store_file), os.O_RDONLY | os.O_NOFOLLOW)
        try:
            chunks: list[bytes] = []
            while True:
                buf = os.read(rfd, 65536)
                if not buf:
                    break
                chunks.append(buf)
            raw = b"".join(chunks)
        finally:
            os.close(rfd)
        data = self._fernet.decrypt(raw)
        loaded = json.loads(data.decode("utf-8"))
        return loaded if isinstance(loaded, dict) else {}

    def _write_unlocked(self, data: dict[str, Any]) -> None:
        blob = self._fernet.encrypt(json.dumps(data).encode("utf-8"))
        tmp = self.store_file.with_suffix(".tmp")
        if tmp.is_symlink():
            raise PermissionError(f"Refusing symlinked temp credential path: {tmp}")
        fd2 = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        try:
            os.write(fd2, blob)
            os.fsync(fd2)
        finally:
            os.close(fd2)
        os.replace(tmp, self.store_file)
        os.chmod(self.store_file, 0o600)

    def _meta_unlocked(self, data: dict[str, Any]) -> dict[str, int]:
        meta = data.get("__generations__")
        if not isinstance(meta, dict):
            meta = {}
            data["__generations__"] = meta
        return meta

    def put(self, ref: str, value: dict[str, Any]) -> int:
        fd = self._lock()
        try:
            data = self._read_unlocked()
            meta = self._meta_unlocked(data)
            next_gen = int(meta.get(ref, 0)) + 1
            meta[ref] = next_gen
            data[ref] = value
            self._write_unlocked(data)
            return next_gen
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def get(self, ref: str) -> Optional[dict[str, Any]]:
        fd = self._lock()
        try:
            val = self._read_unlocked().get(ref)
            return val if isinstance(val, dict) else None
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def get_with_generation(self, ref: str) -> tuple[Optional[dict[str, Any]], int]:
        """Atomically read a credential value along with its monotonic generation counter (STS-R15-012, STS-R15-018)."""
        fd = self._lock()
        try:
            data = self._read_unlocked()
            meta = data.get("__generations__") if isinstance(data.get("__generations__"), dict) else {}
            val = data.get(ref)
            gen = int(meta.get(ref, 0))
            return (val if isinstance(val, dict) else None), gen
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def put_if_generation(
        self,
        ref: str,
        value: dict[str, Any],
        expected_generation: int,
        *,
        require_existing: bool = True,
    ) -> int:
        """Compare-and-swap credential update (STS-R15-012, STS-R15-018).

        Refuses to overwrite if the generation changed concurrently or if `require_existing=True`
        and the credential was deleted (preventing resurrection of disconnected accounts).
        """
        fd = self._lock()
        try:
            data = self._read_unlocked()
            meta = self._meta_unlocked(data)
            if require_existing and ref not in data:
                raise CredentialGenerationConflictError(f"Credential '{ref}' was deleted concurrently; refusing to resurrect.")
            current_gen = int(meta.get(ref, 0))
            if current_gen != int(expected_generation):
                raise CredentialGenerationConflictError(
                    f"Credential '{ref}' generation conflict: expected {expected_generation}, observed {current_gen}"
                )
            next_gen = current_gen + 1
            meta[ref] = next_gen
            data[ref] = value
            self._write_unlocked(data)
            return next_gen
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def update_atomic(
        self,
        ref: str,
        updater: Callable[[Optional[dict[str, Any]], int], Optional[dict[str, Any]]],
    ) -> tuple[Optional[dict[str, Any]], int]:
        """Run an atomic read-modify-write callback under the store lock."""
        fd = self._lock()
        try:
            data = self._read_unlocked()
            meta = self._meta_unlocked(data)
            cur = data.get(ref)
            cur_dict = dict(cur) if isinstance(cur, dict) else None
            gen = int(meta.get(ref, 0))
            updated = updater(cur_dict, gen)
            if updated is None:
                return cur_dict, gen
            next_gen = gen + 1
            meta[ref] = next_gen
            data[ref] = updated
            self._write_unlocked(data)
            return updated, next_gen
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def delete(self, ref: str) -> None:
        fd = self._lock()
        try:
            data = self._read_unlocked()
            meta = self._meta_unlocked(data)
            data.pop(ref, None)
            # Bump generation on delete so any in-flight CAS write sees a conflict and cannot resurrect it
            meta[ref] = int(meta.get(ref, 0)) + 1
            self._write_unlocked(data)
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def refs(self) -> list[str]:
        fd = self._lock()
        try:
            return [k for k in self._read_unlocked().keys() if k != "__generations__"]
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
