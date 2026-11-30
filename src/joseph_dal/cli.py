"""Operator commands for provider authentication status."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from joseph_api import AuthDeclaration, resolve_auth
from joseph_api.env import Registry

from joseph_dal.exceptions import ProviderDiscoveryError
from joseph_dal.host import _entry_points, _load_entry_point
from joseph_dal.protocols import PROVIDER_ENTRY_POINT_GROUP, AuthDeclaring


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="joseph-dal")
    commands = parser.add_subparsers(dest="command", required=True)
    auth = commands.add_parser("auth")
    actions = auth.add_subparsers(dest="action", required=True)
    status = actions.add_parser("status")
    status.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    providers: list[dict[str, object]] = []
    declarations: dict[str, AuthDeclaration] = {}
    try:
        for ep in _entry_points(PROVIDER_ENTRY_POINT_GROUP):
            obj = _load_entry_point(ep)
            if not isinstance(obj, AuthDeclaring):
                providers.append({"entry_point": ep.name, "auth": None})
                continue
            declaration = obj.auth
            previous = declarations.get(declaration.provider)
            if previous is not None:
                keys = previous.disagreeing_keys(declaration)
                if keys:
                    raise ProviderDiscoveryError(
                        f"conflicting credential declarations for {declaration.provider}: {keys}"
                    )
            declarations[declaration.provider] = declaration
            registry = Registry()
            registry.reserve(declaration.provider, declaration.prefix)
            registry.finalize()
            credentials = resolve_auth(declaration, registry=registry)
            providers.append(
                {
                    "entry_point": ep.name,
                    "provider": declaration.provider,
                    "auth_source": credentials.auth_source.as_dict(),
                    "file_permissions": "ok"
                    if credentials.auth_source.path is not None
                    else "absent",
                    "fields": [
                        {"name": field, "source": credentials.source(field), "present": True}
                        for field in declaration.fields
                    ],
                }
            )
    except (ValueError, ProviderDiscoveryError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps({"providers": providers}))
    else:
        for provider in providers:
            print(provider["entry_point"])
            if "file_permissions" in provider:
                print(f"  file permissions: {provider['file_permissions']}")
            fields = provider.get("fields", [])
            assert isinstance(fields, list)
            for field in fields:
                print(f"  {field['name']}  {field['source']}  {str(field['present']).lower()}")
    return 0
