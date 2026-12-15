"""Translate CLI inputs to public operations without owning generation rules."""

from argparse import Namespace

from lakehouse_lab.delivery import verify_batch
from lakehouse_lab.generation import GenerationConfig, execute_generation
from lakehouse_lab.generation.history import ConfigurationError, StateError
from lakehouse_lab.generation.state import STATE_VERSION, ReservationConfig
from lakehouse_lab.generation.state_store import StateStore


def _config(**values) -> GenerationConfig:
    try:
        return GenerationConfig(**values)
    except ValueError as exc:
        raise ConfigurationError(
            "Check generation dimensions and season bounds"
        ) from exc


def _source(args: Namespace, store: StateStore) -> dict:
    if args.action == "init":
        config = _config(
            source_system=args.source_system,
            seed=args.seed,
            crops=args.crops,
            seasons=args.seasons,
            first_season_year=args.first_season_year,
            locations=args.locations,
            genotypes_per_crop=args.genotypes_per_crop,
            genotypes_per_trial=min(
                args.genotypes_per_crop, GenerationConfig().genotypes_per_trial
            ),
        )
        try:
            store.initialize(config)
        except FileExistsError as exc:
            raise StateError("Source directory already exists") from exc
    state, refs = store.load()
    ids = state.next_identifiers
    pending = state.pending_request
    status = "pending" if pending else "ready"
    return dict(
        status="initialized" if args.action == "init" else status,
        source_system=state.source_system,
        state_version=STATE_VERSION,
        revision=state.revision,
        completed_requests=len(state.completed_requests),
        next_mode=state.next_mode,
        next_identifiers=dict(
            trial=f"TRL{ids.trial:04}",
            plot=f"PLT{ids.plot:06}",
            observation=f"OBS{ids.observation:06}",
        ),
        reference_counts={
            name: len(getattr(refs, name))
            for name in ("crops", "seasons", "locations", "genotypes", "traits")
        },
        pending_request=dict(
            request_id=str(pending.request_id),
            batch_id=str(pending.batch_id),
            mode=pending.config.mode,
            status="reserved",
        )
        if pending
        else None,
    )


def run_command(args: Namespace) -> dict:
    if args.command == "verify":
        manifest = verify_batch(args.manifest, args.output_root)
        return dict(
            status="verified",
            verified=True,
            schema_version=manifest.schema_version,
            mode=manifest.mode,
            batch_id=manifest.batch_id,
            file_count=len(manifest.files),
            record_count=manifest.record_count,
        )
    store = StateStore(args.state_root, args.source_system)
    if args.command == "source":
        return _source(args, store)
    _, refs = store.load()
    config = _config(
        source_system=args.source_system,
        seed=args.seed,
        crops=len(refs.crops),
        seasons=len(refs.seasons),
        locations=len(refs.locations),
        first_season_year=refs.seasons[0].start_date.year,
        genotypes_per_crop=len(refs.genotypes) // len(refs.crops),
        trials=args.trials,
        genotypes_per_trial=args.genotypes_per_trial,
        replications=args.replications,
    )
    settings = ReservationConfig(
        config,
        mode=args.mode,
        anomalies=args.anomalies,
        rows_per_file=args.rows_per_file,
    )
    result = execute_generation(
        args.request_id,
        settings,
        state_root=args.state_root,
        staging_root=args.staging_root,
        output_root=args.output_root,
    )
    return dict(
        status=result.status,
        verified=True,
        source_system=args.source_system,
        request_id=str(result.request_id),
        batch_id=str(result.batch_id),
        mode=result.mode,
        revision=result.revision,
        trials=config.trials,
        file_count=result.file_count,
        record_count=result.record_count,
        manifest_path=str(result.manifest_path.relative_to(args.output_root)),
    )
