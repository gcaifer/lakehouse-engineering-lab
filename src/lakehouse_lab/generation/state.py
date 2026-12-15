"""Source identity, clean sequence allocation and pending work. No filesystem I/O."""

import json
import re
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from uuid import UUID, uuid4

from lakehouse_lab.delivery import BatchManifest
from lakehouse_lab.delivery.schema import Mode

from .anomaly_config import HEIGHT_SCENARIOS, OBSERVATION_SCENARIOS, AnomalyConfig
from .config import GenerationConfig
from .history import (
    CompletedRequest,
    ConfigurationError,
    RequestConflictError,
    StateError,
)
from .reference_data import ReferenceData

STATE_VERSION = "2.0.0"
# Bump when the same inputs no longer reproduce a pending batch.
GENERATOR_VERSION = "2"
RESERVED_PLOT_START = 900_000
RESERVED_PLOT_END = 999_999


def validate_source(name: str) -> None:
    if not isinstance(name, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", name
    ):
        raise ConfigurationError("Expected a safe source_system directory name")


def canonical_json(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _rate_text(value: int | float | Decimal) -> str:
    # Keep the exact decimal spelling without context-dependent rounding.
    text = format(Decimal(str(value)), "f")
    return (text.rstrip("0").rstrip(".") if "." in text else text) if value else "0"


@dataclass(frozen=True, slots=True)
class ReservationConfig:
    """Requested inputs. Automatic metadata is assigned only after fingerprinting."""

    generation: GenerationConfig
    mode: Mode = "initial"
    anomalies: AnomalyConfig = AnomalyConfig()
    rows_per_file: int = 10_000

    def __post_init__(self) -> None:
        validate_source(self.generation.source_system)
        # A reloaded request must compare equal even for rates such as float 0.1.
        rates = {
            name: Decimal(_rate_text(getattr(self.anomalies, name)))
            for name in (*OBSERVATION_SCENARIOS, "invalid_category")
        }
        object.__setattr__(self, "anomalies", replace(self.anomalies, **rates))
        if self.mode not in ("initial", "incremental"):
            raise ConfigurationError("Unknown reservation mode")
        if type(self.rows_per_file) is not int or self.rows_per_file < 1:
            raise ConfigurationError("rows_per_file must be a positive integer")
        if (
            self.mode == "incremental"
            and self.anomalies.enabled
            and self.anomalies.invalid_category
        ):
            raise ConfigurationError("Incremental batches contain no locations")

    def expected_counts(self) -> dict[str, int]:
        """Compute exported row counts, including duplicates, before reserving."""
        generation = self.generation
        plots = (
            generation.trials * generation.genotypes_per_trial * generation.replications
        )
        observations = 4 * plots
        if sum(self.anomalies.count(k, observations) for k in HEIGHT_SCENARIOS) > plots:
            raise ConfigurationError("Too many height anomalies for reserved plots")
        counts = dict(
            trials=generation.trials,
            plots=plots,
            observations=observations
            + self.anomalies.count("duplicate_record", observations),
        )
        if self.mode == "initial":
            counts.update(
                crops=generation.crops,
                seasons=generation.seasons,
                locations=generation.locations,
                genotypes=generation.crops * generation.genotypes_per_crop,
                traits=4,
            )
        return counts

    def normalized(self) -> dict:
        generation = asdict(self.generation)
        # The reservation owns the delivery mode.
        generation.pop("mode")
        if self.generation.batch_id is not None:
            generation["batch_id"] = str(self.generation.batch_id)
        if self.generation.generated_at is not None:
            generation["generated_at"] = self.generation.generated_at.isoformat()
        anomalies = asdict(self.anomalies)
        for name, rate in anomalies.items():
            if name not in ("seed", "enabled"):
                anomalies[name] = _rate_text(rate)
        return dict(
            mode=self.mode,
            generation=generation,
            anomalies=anomalies,
            rows_per_file=self.rows_per_file,
        )

    @property
    def fingerprint(self) -> str:
        return sha256(canonical_json(self.normalized())).hexdigest()


@dataclass(frozen=True, slots=True)
class NextIdentifiers:
    trial: int = 1
    plot: int = 1
    observation: int = 1

    def __post_init__(self) -> None:
        if any(
            type(n) is not int or n < 1
            for n in (self.trial, self.plot, self.observation)
        ):
            raise StateError("Identifiers must be positive integers")
        # The first reserved value is a valid exhausted cursor, never an allocation.
        if self.plot > RESERVED_PLOT_START:
            raise StateError("Plot sequence exhausted before the anomaly range")


@dataclass(frozen=True, slots=True)
class Reservation:
    start: NextIdentifiers
    stop: NextIdentifiers

    @classmethod
    def allocate(
        cls, start: NextIdentifiers, config: GenerationConfig
    ) -> "Reservation":
        plots = config.trials * config.genotypes_per_trial * config.replications
        return cls(
            start,
            NextIdentifiers(
                start.trial + config.trials,
                start.plot + plots,
                start.observation + 4 * plots,
            ),
        )


@dataclass(frozen=True, slots=True)
class PendingRequest:
    request_id: UUID
    batch_id: UUID
    generated_at: datetime
    base_revision: int
    config: ReservationConfig
    identifiers: Reservation

    def __post_init__(self) -> None:
        if not isinstance(self.request_id, UUID) or not isinstance(self.batch_id, UUID):
            raise StateError("Request and batch identifiers must be UUIDs")
        if type(self.base_revision) is not int or self.base_revision < 0:
            raise StateError("Invalid base revision")
        if (
            not isinstance(self.generated_at, datetime)
            or self.generated_at.tzinfo != UTC
            or self.generated_at.microsecond
        ):
            raise StateError("Expected a UTC timestamp at second precision")
        generation = self.config.generation
        if generation.batch_id not in (
            None,
            self.batch_id,
        ) or generation.generated_at not in (None, self.generated_at):
            raise StateError("Explicit metadata differs from pending delivery")
        if self.identifiers != Reservation.allocate(self.identifiers.start, generation):
            raise StateError("Reserved identifiers differ from clean counts")


@dataclass(frozen=True, slots=True)
class SourceState:
    source_system: str
    reference_sha256: str
    revision: int = 0
    next_identifiers: NextIdentifiers = NextIdentifiers()
    last_completed_batch_id: UUID | None = None
    pending_request: PendingRequest | None = None
    completed_requests: tuple[CompletedRequest, ...] = ()

    def __post_init__(self) -> None:
        validate_source(self.source_system)
        if not isinstance(self.reference_sha256, str) or not re.fullmatch(
            "[0-9a-f]{64}", self.reference_sha256
        ):
            raise StateError("Invalid reference checksum")
        if type(self.revision) is not int or self.revision < 0:
            raise StateError("Invalid state revision")
        ids = self.next_identifiers
        cursor = NextIdentifiers()
        requests, batches = set(), set()
        last = None
        for revision, entry in enumerate(self.completed_requests, 1):
            if entry.request_id in requests or entry.batch_id in batches:
                raise StateError("Duplicate request or batch in history")
            if entry.revision != revision or entry.identifiers.start != cursor:
                raise StateError("Discontinuous completion history")
            cursor = entry.identifiers.stop
            last = entry.batch_id
            requests.add(entry.request_id)
            batches.add(last)
        if (
            len(self.completed_requests) != self.revision
            or cursor != ids
            or last != self.last_completed_batch_id
        ):
            raise StateError("Committed state differs from history")
        pending = self.pending_request
        if pending and (
            pending.base_revision != self.revision
            or pending.identifiers.start != ids
            or pending.config.generation.source_system != self.source_system
            or pending.config.mode != self.next_mode
            or pending.batch_id in batches
            or pending.request_id in requests
        ):
            raise StateError("Pending request does not match committed state")

    @property
    def next_mode(self) -> Mode:
        return "initial" if self.revision == 0 else "incremental"

    def reserve(self, request_id: UUID, config: ReservationConfig) -> "SourceState":
        """Reserve half-open ranges without advancing the committed counters."""
        if self.pending_request:
            if (
                self.pending_request.request_id == request_id
                and self.pending_request.config.fingerprint == config.fingerprint
            ):
                return self
            raise RequestConflictError(
                "Resolve the pending request before changing inputs"
            )
        generation = config.generation
        # Reject impossible deliveries before they can block all later requests.
        allocation = Reservation.allocate(self.next_identifiers, generation)
        if max(config.expected_counts().values()) > 9999 * config.rows_per_file:
            raise ConfigurationError("Delivery exceeds 9999 files per entity")
        pending = PendingRequest(
            request_id,
            generation.batch_id or uuid4(),
            (
                generation.generated_at or datetime.now(UTC).replace(microsecond=0)
            ).astimezone(UTC),
            self.revision,
            config,
            allocation,
        )
        return replace(self, pending_request=pending)

    def advance(
        self, pending: PendingRequest, manifest: BatchManifest
    ) -> "SourceState":
        """The coordinator must verify publication before requesting this transition."""
        if self.pending_request is None or pending != self.pending_request:
            raise StateError("No matching pending request")
        return replace(
            self,
            revision=self.revision + 1,
            next_identifiers=pending.identifiers.stop,
            last_completed_batch_id=pending.batch_id,
            pending_request=None,
            completed_requests=(
                *self.completed_requests,
                CompletedRequest.from_verified(pending, manifest),
            ),
        )


def validate_references(config: ReservationConfig, refs: ReferenceData) -> None:
    generation = config.generation
    if config.mode == "incremental" and (
        generation.crops != len(refs.crops)
        or generation.locations != len(refs.locations)
        or generation.seasons != len(refs.seasons)
        or generation.first_season_year != refs.seasons[0].start_date.year
        or generation.genotypes_per_crop * len(refs.crops) != len(refs.genotypes)
    ):
        raise ConfigurationError(
            "Incremental inputs cannot redefine the reference snapshot"
        )
    if config.mode == "initial" and refs != ReferenceData.from_config(
        config.generation
    ):
        raise ConfigurationError(
            "Initial configuration differs from reference snapshot"
        )
