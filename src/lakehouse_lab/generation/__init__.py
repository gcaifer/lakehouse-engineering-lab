"""Public interface for synthetic field trials."""

from .config import GenerationConfig
from .generator import generate_dataset
from .models import GeneratedDataset

__all__ = ["GeneratedDataset", "GenerationConfig", "generate_dataset"]
