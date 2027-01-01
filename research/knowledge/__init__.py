"""Read-only knowledge adapters connecting Quote research engines to local corpora."""

from .company_profile_adapter import (
    DEFAULT_PHASE1_CORPUS_ROOT,
    KNOWLEDGE_MODULE_ID,
    KNOWLEDGE_SCHEMA_VERSION,
    READ_INDEX_FILENAME,
    CompanyProfileKnowledgeAdapter,
)

__all__ = [
    "CompanyProfileKnowledgeAdapter",
    "DEFAULT_PHASE1_CORPUS_ROOT",
    "KNOWLEDGE_MODULE_ID",
    "KNOWLEDGE_SCHEMA_VERSION",
    "READ_INDEX_FILENAME",
]
