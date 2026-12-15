"""Versioned local JSON storage for one trusted, single-writer source root."""

import json
import os
from dataclasses import asdict
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID

from lakehouse_lab.delivery import BatchManifest

from .anomaly_config import AnomalyConfig
from .config import GenerationConfig
from .history import CompletedRequest
from .models import Crop, Genotype, Location, Season, Trait
from .reference_data import ReferenceData
from .state import (
    GENERATOR_VERSION,
    STATE_VERSION,
    NextIdentifiers,
    PendingRequest,
    Reservation,
    ReservationConfig,
    SourceState,
    StateError,
    canonical_json,
    validate_references,
    validate_source,
)


def _snapshot(source: str, refs: ReferenceData) -> bytes:
    data = asdict(refs)
    for season in data["seasons"]:
        for key in ("start_date", "end_date"):
            season[key] = season[key].isoformat()
    return canonical_json(
        dict(state_version=STATE_VERSION, source_system=source, **data)
    )


def _encode(state: SourceState) -> bytes:
    data = asdict(state)
    data["state_version"] = STATE_VERSION
    history = {}
    for item in data["completed_requests"]:
        item["batch_id"] = str(item["batch_id"])
        item["generated_at"] = item["generated_at"].isoformat()
        history[str(item.pop("request_id"))] = item
    data["completed_requests"] = history
    if state.last_completed_batch_id:
        data["last_completed_batch_id"] = str(state.last_completed_batch_id)
    pending = state.pending_request
    if pending:
        data["pending_request"] = dict(
            request_id=str(pending.request_id),
            batch_id=str(pending.batch_id),
            generated_at=pending.generated_at.isoformat(),
            base_revision=pending.base_revision,
            identifiers=asdict(pending.identifiers),
            config=pending.config.normalized(),
            configuration_sha256=pending.config.fingerprint,
            generator_version=GENERATOR_VERSION,
        )
    data["state_sha256"] = sha256(canonical_json(data)).hexdigest()
    return canonical_json(data)


def _pending(data: dict) -> PendingRequest:
    if data["generator_version"] != GENERATOR_VERSION:
        raise StateError("Unsupported pending generator version")
    params = data["config"]
    generation = params["generation"]
    if generation["batch_id"] is not None:
        generation["batch_id"] = UUID(generation["batch_id"])
    if generation["generated_at"] is not None:
        generation["generated_at"] = datetime.fromisoformat(generation["generated_at"])
    rates = params["anomalies"]
    for key in rates.keys() - {"seed", "enabled"}:
        rates[key] = Decimal(rates[key])
    config = ReservationConfig(
        GenerationConfig(**generation),
        params["mode"],
        AnomalyConfig(**rates),
        params["rows_per_file"],
    )
    if data["configuration_sha256"] != config.fingerprint:
        raise StateError("Configuration fingerprint mismatch")
    ids = data["identifiers"]
    return PendingRequest(
        UUID(data["request_id"]),
        UUID(data["batch_id"]),
        datetime.fromisoformat(data["generated_at"]),
        data["base_revision"],
        config,
        Reservation(NextIdentifiers(**ids["start"]), NextIdentifiers(**ids["stop"])),
    )


def _history(entries: dict) -> tuple[CompletedRequest, ...]:
    records = []
    for key, item in entries.items():
        item["batch_id"] = UUID(item["batch_id"])
        item["generated_at"] = datetime.fromisoformat(item["generated_at"])
        ids = item["identifiers"]
        item["identifiers"] = Reservation(
            NextIdentifiers(**ids["start"]), NextIdentifiers(**ids["stop"])
        )
        records.append(CompletedRequest(request_id=UUID(key), **item))
    return tuple(sorted(records, key=lambda entry: entry.revision))


def _decode(raw: bytes) -> SourceState:
    try:
        data = json.loads(raw)
        if data["state_version"] != STATE_VERSION:
            raise StateError("Unsupported source state version")
        checksum = data.pop("state_sha256")
        if checksum != sha256(canonical_json(data)).hexdigest():
            raise StateError("State checksum mismatch")
        last = data["last_completed_batch_id"]
        pending = data["pending_request"]
        state = SourceState(
            data["source_system"],
            data["reference_sha256"],
            data["revision"],
            NextIdentifiers(**data["next_identifiers"]),
            UUID(last) if last is not None else None,
            _pending(pending) if pending is not None else None,
            _history(data["completed_requests"]),
        )
        # Reject noncanonical encodings, unexpected fields and duplicate keys.
        if _encode(state) != raw:
            raise StateError("Noncanonical state document")
        return state
    except StateError:
        raise
    except (TypeError, ValueError, KeyError, AttributeError, ArithmeticError) as exc:
        raise StateError("Invalid source state") from exc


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
        content = _snapshot(self.source_system, ReferenceData.from_config(config))
        state = SourceState(self.source_system, sha256(content).hexdigest())
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=False)
        _write(self.reference_path, content, create=True)
        _write(self.state_path, _encode(state), create=True)
        return state

    def load(self) -> tuple[SourceState, ReferenceData]:
        """Read both documents and match the clean snapshot against committed state."""
        self._check_paths()
        if not self.state_path.is_file() or not self.reference_path.is_file():
            raise StateError("Missing source state or reference snapshot")
        state = _decode(self.state_path.read_bytes())
        if state.source_system != self.source_system:
            raise StateError("State belongs to another source")
        raw = self.reference_path.read_bytes()
        if sha256(raw).hexdigest() != state.reference_sha256:
            raise StateError("Reference checksum mismatch")
        data = json.loads(raw)
        seasons = []
        for item in data["seasons"]:
            for key in ("start_date", "end_date"):
                item[key] = date.fromisoformat(item[key])
            seasons.append(Season(**item))
        refs = ReferenceData(
            tuple(Crop(**r) for r in data["crops"]),
            tuple(seasons),
            tuple(Location(**r) for r in data["locations"]),
            tuple(Genotype(**r) for r in data["genotypes"]),
            tuple(Trait(**r) for r in data["traits"]),
        )
        if _snapshot(self.source_system, refs) != raw:
            raise StateError("Unexpected reference snapshot format")
        return state, refs

    def reserve(self, request_id: UUID, config: ReservationConfig) -> PendingRequest:
        state, refs = self.load()
        validate_references(config, refs)
        updated = state.reserve(request_id, config)
        if updated != state:
            _write(self.state_path, _encode(updated))
        assert updated.pending_request is not None
        return updated.pending_request

    def advance(self, pending: PendingRequest, manifest: BatchManifest) -> SourceState:
        """Advance counters only after the caller verifies publication."""
        state, _ = self.load()
        updated = state.advance(pending, manifest)
        _write(self.state_path, _encode(updated))
        return updated
