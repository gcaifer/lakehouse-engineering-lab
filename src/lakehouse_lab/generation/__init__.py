"""Public interface for synthetic field trials."""

from .anomalies import InjectionResult, inject_anomalies
from .anomaly_config import AnomalyConfig
from .config import GenerationConfig
from .generator import generate_dataset
from .models import GeneratedDataset
from .serialization import SerializationResult, StagedFile, serialize_dataset
from .source_records import SourceDataset, to_source_records

__all__ = [
    "serialize_dataset",
    "SerializationResult",
    "StagedFile",
    "GeneratedDataset",
    "GenerationConfig",
    "generate_dataset",
    "AnomalyConfig",
    "InjectionResult",
    "inject_anomalies",
    "SourceDataset",
    "to_source_records",
]
