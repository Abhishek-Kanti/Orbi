"""MOD-09: OpenFGA Authorization, Policy Versioning & Stage-1/Stage-2 Discovery."""

from orbi.modules.mod09_authz.client import (
    OpenFGAClient,
    OpenFGAClientError,
    OpenFGAError,
    OpenFGAUnavailableError,
    TupleKey,
)
from orbi.modules.mod09_authz.discovery import ToolDiscoveryService
from orbi.modules.mod09_authz.model import (
    ORBI_AUTHZ_MODEL_JSON,
    clone_default_model,
    compute_model_schema_hash,
)
from orbi.modules.mod09_authz.service import (
    AuthorizationService,
    CheckResult,
    MemoryAuthzFilterResult,
    PolicyState,
    Stage1DiscoveryResult,
    Stage2AuthzResult,
    format_ref,
)

__all__ = [
    "AuthorizationService",
    "CheckResult",
    "MemoryAuthzFilterResult",
    "ORBI_AUTHZ_MODEL_JSON",
    "OpenFGAClient",
    "OpenFGAClientError",
    "OpenFGAError",
    "OpenFGAUnavailableError",
    "PolicyState",
    "Stage1DiscoveryResult",
    "Stage2AuthzResult",
    "ToolDiscoveryService",
    "TupleKey",
    "clone_default_model",
    "compute_model_schema_hash",
    "format_ref",
]
