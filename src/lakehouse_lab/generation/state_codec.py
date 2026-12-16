"""Canonical source state and reference snapshot encoding without filesystem I/O."""

import json
from dataclasses import asdict
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
from uuid import UUID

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
)


def encode_references(source: str, refs: ReferenceData) -> bytes:
    """Serialize the clean, source-bound reference snapshot."""
    data = asdict(refs)
    for season in data["seasons"]:
        for key in ("start_date", "end_date"):
            season[key] = season[key].isoformat()
    return canonical_json(
        dict(state_version=STATE_VERSION, source_system=source, **data)
    )


def encode_state(state: SourceState) -> bytes:
    """Serialize state including its checksum over the unsigned document."""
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


def decode_state(raw: bytes) -> SourceState:
    """Check version, digest, state invariants and exact canonical bytes."""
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
        if encode_state(state) != raw:
            raise StateError("Noncanonical state document")
        return state
    except StateError:
        raise
    except (TypeError, ValueError, KeyError, AttributeError, ArithmeticError) as exc:
        raise StateError("Invalid source state") from exc


def decode_references(raw: bytes, state: SourceState) -> ReferenceData:
    """Verify the snapshot digest, source identity and canonical representation."""
    if sha256(raw).hexdigest() != state.reference_sha256:
        raise StateError("Reference checksum mismatch")
    try:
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
        if encode_references(state.source_system, refs) != raw:
            raise StateError("Unexpected reference snapshot format")
        return refs
    except StateError:
        raise
    except (TypeError, ValueError, KeyError, AttributeError, OverflowError) as exc:
        raise StateError("Invalid reference snapshot") from exc


def initial_documents(config: GenerationConfig) -> tuple[SourceState, bytes]:
    """Build revision zero and the exact reference bytes covered by its digest."""
    raw = encode_references(config.source_system, ReferenceData.from_config(config))
    return SourceState(config.source_system, sha256(raw).hexdigest()), raw
