"""Household-extensible OpenFGA 1.1 JSON authorization model (ADR-002 / HLD §E.3)."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

from orbi.security.canonical import sha256_canonical_json


def _direct_only(user_types: list[dict[str, str]]) -> dict[str, Any]:
    return {"directly_related_user_types": user_types}


ORBI_AUTHZ_MODEL_JSON: dict[str, Any] = {
    "schema_version": "1.1",
    "type_definitions": [
        {"type": "user"},
        {
            "type": "platform",
            "relations": {
                "projection_operator": {"this": {}},
            },
            "metadata": {
                "relations": {
                    "projection_operator": _direct_only([{"type": "user"}]),
                }
            },
        },
        {
            "type": "tenant",
            "relations": {
                "admin": {"this": {}},
                "member": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "admin"}},
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "admin": _direct_only([{"type": "user"}]),
                    "member": _direct_only([{"type": "user"}]),
                }
            },
        },
        {
            "type": "instance",
            "relations": {
                "tenant": {"this": {}},
                "operator": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {
                                "tupleToUserset": {
                                    "tupleset": {"relation": "tenant"},
                                    "computedUserset": {"relation": "admin"},
                                }
                            },
                        ]
                    }
                },
                "member_user": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "operator"}},
                            {
                                "tupleToUserset": {
                                    "tupleset": {"relation": "tenant"},
                                    "computedUserset": {"relation": "member"},
                                }
                            },
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "operator": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "admin"}]
                    ),
                    "member_user": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "member"}]
                    ),
                }
            },
        },
        {
            "type": "agent",
            "relations": {
                "tenant": {"this": {}},
                "owner": {"this": {}},
                "allowed_user": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner"}},
                            {
                                "tupleToUserset": {
                                    "tupleset": {"relation": "tenant"},
                                    "computedUserset": {"relation": "admin"},
                                }
                            },
                        ]
                    }
                },
                "configured_tool": {"this": {}},
            },
            "metadata": {
                "relations": {
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "owner": _direct_only([{"type": "user"}]),
                    "allowed_user": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "member"}]
                    ),
                    "configured_tool": _direct_only([{"type": "tool"}]),
                }
            },
        },
        {
            "type": "tool",
            "relations": {
                "owner": {"this": {}},
                "tenant": {"this": {}},
                "allowed_agent": {"this": {}},
                "allowed_user": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner"}},
                        ]
                    }
                },
                "allowed_instance": {"this": {}},
            },
            "metadata": {
                "relations": {
                    "owner": _direct_only([{"type": "user"}]),
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "allowed_agent": _direct_only([{"type": "agent"}]),
                    "allowed_user": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "member"}]
                    ),
                    "allowed_instance": _direct_only([{"type": "instance"}]),
                }
            },
        },
        {
            "type": "skill",
            "relations": {
                "owner": {"this": {}},
                "tenant": {"this": {}},
                "published_reader": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner"}},
                        ]
                    }
                },
                "invoker": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner"}},
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "owner": _direct_only([{"type": "user"}]),
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "published_reader": _direct_only(
                        [
                            {"type": "user"},
                            {"type": "agent"},
                            {"type": "tenant", "relation": "member"},
                        ]
                    ),
                    "invoker": _direct_only([{"type": "user"}, {"type": "agent"}]),
                }
            },
        },
        {
            "type": "resource",
            "relations": {
                "owner": {"this": {}},
                "tenant": {"this": {}},
                "approver": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner"}},
                        ]
                    }
                },
                "writer": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner"}},
                        ]
                    }
                },
                "reader": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "writer"}},
                            {"computedUserset": {"relation": "owner"}},
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "owner": _direct_only([{"type": "user"}]),
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "approver": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "admin"}]
                    ),
                    "writer": _direct_only(
                        [
                            {"type": "user"},
                            {"type": "agent"},
                            {"type": "tenant", "relation": "member"},
                        ]
                    ),
                    "reader": _direct_only(
                        [
                            {"type": "user"},
                            {"type": "agent"},
                            {"type": "tenant", "relation": "member"},
                        ]
                    ),
                }
            },
        },
        {
            "type": "memory_unit",
            "relations": {
                "owner_principal": {"this": {}},
                "tenant": {"this": {}},
                "shared_tenant": {"this": {}},
                "reader": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                            {
                                "tupleToUserset": {
                                    "tupleset": {"relation": "shared_tenant"},
                                    "computedUserset": {"relation": "member"},
                                }
                            },
                        ]
                    }
                },
                "curator": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                            {
                                "tupleToUserset": {
                                    "tupleset": {"relation": "shared_tenant"},
                                    "computedUserset": {"relation": "admin"},
                                }
                            },
                        ]
                    }
                },
                "deleter": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                            {
                                "tupleToUserset": {
                                    "tupleset": {"relation": "shared_tenant"},
                                    "computedUserset": {"relation": "admin"},
                                }
                            },
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "owner_principal": _direct_only([{"type": "user"}]),
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "shared_tenant": _direct_only([{"type": "tenant"}]),
                    "reader": _direct_only([{"type": "user"}]),
                    "curator": _direct_only([{"type": "user"}]),
                    "deleter": _direct_only([{"type": "user"}]),
                }
            },
        },
        {
            "type": "interaction_request",
            "relations": {
                "owner_principal": {"this": {}},
                "tenant": {"this": {}},
                "responder": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                        ]
                    }
                },
                "approver": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                        ]
                    }
                },
                "session_controller": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                        ]
                    }
                },
                "canceller": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "owner_principal": _direct_only([{"type": "user"}]),
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "responder": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "member"}]
                    ),
                    "approver": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "admin"}]
                    ),
                    "session_controller": _direct_only([{"type": "user"}]),
                    "canceller": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "admin"}]
                    ),
                }
            },
        },
        {
            "type": "approval_request",
            "relations": {
                "owner": {"this": {}},
                "tenant": {"this": {}},
                "approver": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner"}},
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "owner": _direct_only([{"type": "user"}]),
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "approver": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "admin"}]
                    ),
                }
            },
        },
        {
            "type": "responsibility",
            "relations": {
                "owner_principal": {"this": {}},
                "tenant": {"this": {}},
                "primary_target": {"this": {}},
                "delegated_creator": {"this": {}},
                "manager": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "owner_principal": _direct_only([{"type": "user"}]),
                    "tenant": _direct_only([{"type": "tenant"}]),
                    "primary_target": _direct_only([{"type": "agent"}]),
                    "delegated_creator": _direct_only([{"type": "user"}, {"type": "agent"}]),
                    "manager": _direct_only(
                        [{"type": "user"}, {"type": "tenant", "relation": "admin"}]
                    ),
                }
            },
        },
        {
            "type": "automation",
            "relations": {
                "owner_principal": {"this": {}},
                "creator_principal": {"this": {}},
                "execution_target": {"this": {}},
                "scoped_resource": {"this": {}},
                "modifier": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                        ]
                    }
                },
                "executor": {
                    "union": {
                        "child": [
                            {"this": {}},
                            {"computedUserset": {"relation": "owner_principal"}},
                        ]
                    }
                },
            },
            "metadata": {
                "relations": {
                    "owner_principal": _direct_only([{"type": "user"}]),
                    "creator_principal": _direct_only([{"type": "user"}, {"type": "agent"}]),
                    "execution_target": _direct_only([{"type": "agent"}]),
                    "scoped_resource": _direct_only([{"type": "resource"}]),
                    "modifier": _direct_only([{"type": "user"}, {"type": "agent"}]),
                    "executor": _direct_only([{"type": "user"}, {"type": "agent"}]),
                }
            },
        },
    ],
}


def clone_default_model() -> dict[str, Any]:
    """Return a deep copy of the canonical household-extensible OpenFGA 1.1 JSON model."""
    return copy.deepcopy(ORBI_AUTHZ_MODEL_JSON)


def compute_model_schema_hash(model: Mapping[str, Any] | None = None) -> str:
    """Compute SHA-256 hash over RFC 8785 canonical JSON for deterministic drift detection."""
    target = ORBI_AUTHZ_MODEL_JSON if model is None else model
    return sha256_canonical_json(target, allow_floats=False)
