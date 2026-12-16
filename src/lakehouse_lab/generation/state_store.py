"""Versioned local JSON storage for one trusted, single-writer source root."""

import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID

from lakehouse_lab.delivery import BatchManifest

from .config import GenerationConfig
from .reference_data import ReferenceData
from .state import (
    PendingRequest,
    ReservationConfig,
    SourceState,
    StateError,
    validate_references,
    validate_source,
)
from .state_codec import (
    decode_references,
    decode_state,
    encode_state,
    initial_documents,
)


def _write(path: Path, content: bytes, *, create: bool = False) -> None:
    with NamedTemporaryFile(dir=path.parent, delete_on_close=False) as tmp:
        tmp.write(content)
        tmp.flush()
        os.fsync(tmp.fileno())
        tmp.close()
        if create:
            os.link(tmp.name, path)
        else:
            os.replace(tmp.name, path)
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class StateStore:
    """Private generator storage. The caller supplies a trusted root directory."""

    def __init__(self, state_root: str | Path, source_system: str):
        validate_source(source_system)
        self.source_system = source_system
        self.directory = Path(state_root) / source_system
        self.state_path = self.directory / "state.json"
        self.reference_path = self.directory / "reference_data.json"

    def _check_paths(self) -> None:
        if any(
            p.is_symlink()
            for p in (self.directory, self.state_path, self.reference_path)
        ):
            raise StateError("Symlinks are not allowed in source state")

    def initialize(self, config: GenerationConfig) -> SourceState:
        """Create a fresh revision-zero source. Never reset an existing directory."""
        if config.source_system != self.source_system:
            raise StateError("Wrong source system")
        self._check_paths()
        state, content = initial_documents(config)
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=False)
        _write(self.reference_path, content, create=True)
        _write(self.state_path, encode_state(state), create=True)
        return state

    def load(self) -> tuple[SourceState, ReferenceData]:
        """Read both documents and match the clean snapshot against committed state."""
        self._check_paths()
        if not self.state_path.is_file() or not self.reference_path.is_file():
            raise StateError("Missing source state or reference snapshot")
        state = decode_state(self.state_path.read_bytes())
        if state.source_system != self.source_system:
            raise StateError("State belongs to another source")
        return state, decode_references(self.reference_path.read_bytes(), state)

    def reserve(self, request_id: UUID, config: ReservationConfig) -> PendingRequest:
        state, refs = self.load()
        validate_references(config, refs)
        updated = state.reserve(request_id, config)
        if updated != state:
            _write(self.state_path, encode_state(updated))
        assert updated.pending_request is not None
        return updated.pending_request

    def advance(self, pending: PendingRequest, manifest: BatchManifest) -> SourceState:
        """Advance counters only after the caller verifies publication."""
        state, _ = self.load()
        updated = state.advance(pending, manifest)
        _write(self.state_path, encode_state(updated))
        return updated
