import logging
import os

try:
    import fcntl
except ImportError:  # Windows
    fcntl = None


class FolderLocks:
    """
    Keeps two runs from working on the same folders at the same time

    Folders that are changed (target, move sources) are locked exclusively, copy-only sources can be shared.
    The folders themselves are locked (flock), so nothing is written. This also works between containers on the
    same host. The system drops the locks when the process ends. Not available on Windows.
    """

    def __init__(self, exclusive, shared=(), logger=None):
        self.logger = logger or logging.getLogger(__name__)
        self.exclusive = exclusive
        self.shared = shared
        self.descriptors = []

    def acquire(self):
        """
        Lock all folders, wait if another run is using them
        """
        if fcntl is None:
            self.logger.debug('folder locks are not available on this system')
            return

        # One entry per real folder, whatever path is used. A folder that is in both lists is locked exclusively.
        modes = {}
        for folder in self.exclusive:
            self._add(modes, folder, fcntl.LOCK_EX)
        for folder in self.shared:
            self._add(modes, folder, fcntl.LOCK_SH)

        # Same order in all runs, so they can't block each other
        for key in sorted(modes):
            self._lock(*modes[key])

    def release(self):
        for descriptor in self.descriptors:
            os.close(descriptor)
        self.descriptors = []

    def _add(self, modes, folder, mode):
        try:
            info = os.stat(folder)
        except OSError:
            return  # missing sources are reported and skipped by the import
        modes.setdefault((info.st_dev, info.st_ino), (folder, mode))

    def _lock(self, folder, mode):
        try:
            descriptor = os.open(folder, os.O_RDONLY)
            self.descriptors.append(descriptor)
            try:
                fcntl.flock(descriptor, mode | fcntl.LOCK_NB)
            except BlockingIOError:
                self.logger.info('waiting for another run that is using <%s>', folder)
                fcntl.flock(descriptor, mode)
                self.logger.info('continuing')
        except OSError as error:
            # e.g. network file systems without lock support
            self.logger.warning('could not lock <%s>, continuing without a lock: %s', folder, error)
