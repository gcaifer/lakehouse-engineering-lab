"""Public interface for synthetic field trials."""

from lakehouse_lab.delivery import verify_batch

from .anomalies import InjectionResult, inject_anomalies
from .anomaly_config import AnomalyConfig
from .config import GenerationConfig
from .coordinator import ExecutionStatus, GenerationResult, execute_generation
from .generator import generate_dataset
from .incremental import generate_reserved_dataset
from .models import GeneratedDataset
from .publication import PreparedBatch, PublicationResult, prepare_batch, publish_batch
from .serialization import SerializationResult, StagedFile, serialize_dataset
from .source_records import SourceDataset, to_source_records

__all__ = [
    "execute_generation",
    "GenerationResult",
    "ExecutionStatus",
    "verify_batch",
    "prepare_batch",
    "publish_batch",
    "PreparedBatch",
    "PublicationResult",
    "serialize_dataset",
    "SerializationResult",
    "StagedFile",
    "GeneratedDataset",
    "GenerationConfig",
    "generate_dataset",
    "generate_reserved_dataset",
    "AnomalyConfig",
    "InjectionResult",
    "inject_anomalies",
    "SourceDataset",
    "to_source_records",
]
