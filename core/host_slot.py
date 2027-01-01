"""Shared Windows host inference lock, interoperable with Rust File::try_lock.

No model launch here. A dirty marker survives crashes and requires investigation.
Never clear it on startup or while an unverified process may still be running.
"""
import errno
import os
from pathlib import Path

LOCK = Path(__file__).resolve().parent.parent / ".vision-inference.lock"

class SlotBusy(RuntimeError):
    pass

class SlotQuarantined(RuntimeError):
    pass

class HostSlot:
    def __init__(self, path=LOCK):
        self.path = path
        self.fd = None
        self.safe = True

    def __enter__(self):
        # Rust locks the file range; locking byte zero overlaps that range.
        if os.name != "nt":
            raise SlotQuarantined("Windows lock unavailable")
        import msvcrt
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_BINARY)
        try:
            os.lseek(fd,0,os.SEEK_SET)
            try:
                msvcrt.locking(fd,msvcrt.LK_NBLCK,1)
            except OSError as exc:
                if exc.errno in (errno.EACCES,errno.EAGAIN,errno.EDEADLK):
                    raise SlotBusy("VISION inference slot busy") from None
                raise SlotQuarantined("cannot verify inference slot") from None
            if os.fstat(fd).st_size:
                raise SlotQuarantined("VISION inference slot quarantined")
            os.write(fd,b"owned\n")
            os.fsync(fd)
        except BaseException:
            os.close(fd)
            raise
        self.fd=fd
        return self

    def mark_spawn_attempt(self):
        self.safe=False

    def mark_verified_exit(self):
        self.safe=True

    def __exit__(self, *_):
        fd,self.fd=self.fd,None
        if fd is None:
            return
        try:
            if self.safe:
                os.ftruncate(fd,0)
                os.fsync(fd)
        finally:
            # Closing releases the kernel lock; a dirty marker is retained.
            os.close(fd)
