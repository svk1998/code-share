"""Limit what internal users can set when they create a virtual key.

Used by LiteLLM through general_settings.custom_key_policy in config.yaml.
Internal users may set only the fields in ALLOWED_FIELDS. Everything else must
stay empty, or match the defaults and limits in config.yaml. The key type must
be AI APIs. Admins creating their own keys are not limited.
"""

import litellm

# Fields an internal user may set. Add "duration" to let them choose an expiry.
ALLOWED_FIELDS = {
    "key_alias",
    "models",
    "team_id",
    "user_id",
    "organization_id",
    "project_id",
    "key_type",
}

REQUIRED_KEY_TYPE = "llm_api"  # shown as "AI APIs" in the UI

ADMIN_ROLES = {"proxy_admin"}


async def _owner_role(user_id):
    from litellm.proxy.auth.auth_checks import get_user_object
    from litellm.proxy.proxy_server import prisma_client, user_api_key_cache

    user = await get_user_object(
        user_id=user_id,
        prisma_client=prisma_client,
        user_api_key_cache=user_api_key_cache,
        user_id_upsert=False,
    )
    return getattr(user, "user_role", None)


def _config_values(field):
    """Values LiteLLM may have filled in itself from config.yaml."""
    defaults = litellm.default_key_generate_params or {}
    limits = litellm.upperbound_key_generate_params
    return [defaults.get(field), getattr(limits, field, None)]


def _blocked_fields(request):
    blocked = []
    for field, info in type(request).model_fields.items():
        value = getattr(request, field, None)
        if field in ALLOWED_FIELDS or value is None or value in ("", [], {}):
            continue
        if value == info.get_default(call_default_factory=True):
            continue
        if value in _config_values(field):
            continue
        blocked.append(field)
    return blocked


async def internal_user_key_policy(policy_request) -> dict:
    # Later edits are not checked here. The limits in config.yaml still apply.
    if policy_request.operation != "generate":
        return {"decision": True}

    blocked = _blocked_fields(policy_request.request)
    key_type = policy_request.request.key_type
    key_type_ok = getattr(key_type, "value", key_type) == REQUIRED_KEY_TYPE
    if not blocked and key_type_ok:
        return {"decision": True}

    # LiteLLM always sets user_id for a non-admin's own key.
    user_id = policy_request.effective_key.user_id
    if user_id is None:
        return {"decision": True}

    try:
        role = await _owner_role(user_id)
    except Exception:
        role = None  # unknown owner: treat as an internal user

    if role in ADMIN_ROLES:
        return {"decision": True}

    if not key_type_ok:
        return {"decision": False, "message": "Key type must be AI APIs (key_type: llm_api)."}

    return {
        "decision": False,
        "message": "Only the key name and models can be set. Remove: " + ", ".join(blocked),
    }
