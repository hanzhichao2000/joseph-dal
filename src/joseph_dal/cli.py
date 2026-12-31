"""Operator commands for provider authentication and daily queries."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from joseph_api import AuthDeclaration, resolve_auth
from joseph_api.env import Registry

from joseph_dal import daily, export, ingest, market_cli, sync
from joseph_dal.exceptions import ProviderDiscoveryError
from joseph_dal.host import _entry_points, _load_entry_point, _refuse_storage_requirement
from joseph_dal.protocols import PROVIDER_ENTRY_POINT_GROUP, AuthDeclaring


def main(argv: Sequence[str] | None = None) -> int:
    from .pull_cli import legacy_route, route

    status_code = route(sys.argv[1:] if argv is None else argv)
    if status_code is not None:
        return status_code
    return legacy_route(sys.argv[1:] if argv is None else argv, _legacy)


def _legacy(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(prog="joseph-dal")
    commands = parser.add_subparsers(dest="command", required=True)
    daily.add_arguments(commands.add_parser("daily", help="Inspect and read cached contract days"))
    daily.add_bars_arguments(commands.add_parser("bars", help="Read cached minute bars"))
    ingest.add_arguments(commands.add_parser("ingest", help="Publish row-provider cells"))
    export.add_arguments(commands.add_parser("export", help="Export a window to a lake location"))
    sync.add_arguments(commands.add_parser("sync", help="Preview or run named lake profiles"))
    sync.add_arguments(
        commands.add_parser("pull", help="Preview or run named lake profiles"), "pull"
    )
    for command in ("capabilities", "inventory"):
        sync.add_arguments(commands.add_parser(command), command)
    for command in market_cli.ACTIONS:
        market_cli.add(commands.add_parser(command), command)
    auth = commands.add_parser("auth")
    actions = auth.add_subparsers(dest="action", required=True)
    status = actions.add_parser("status")
    status.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    if args.command in ("daily", "bars"):
        return daily.run(args)

    try:
        if args.command in market_cli.ACTIONS or (
            args.command == "pull"
            and (
                args.discover
                or args.mode in market_cli.ASSETS
                or (args.config is not None and args.config.suffix.lower() == ".toml")
                or market_cli.default_profile(args)
            )
        ):
            return market_cli.run(args)
        if args.command in ("sync", "pull", "capabilities", "inventory"):
            if args.command == "pull" and (args.offline or args.max_requests is not None):
                raise ValueError("These controls require a discovery installation")
            if args.command == "pull" and args.preview and args.live:
                raise ValueError("Preview cannot be live")
            if args.command == "pull" and args.as_of is not None:
                raise ValueError("Use --discover with --as-of")
            return sync.run(args)
        if args.command == "ingest":
            return ingest.run(args)
        if args.command == "export":
            return export.run(args)
        output = _status(args.json)
        print(output, end="")
    except Exception as exc:  # noqa: BLE001
        print(str(exc), file=sys.stderr)
        return 1
    return 0


def _status(as_json: bool) -> str:
    providers: list[dict[str, object]] = []
    declarations: dict[str, AuthDeclaration] = {}
    loaded = [(ep, _load_entry_point(ep)) for ep in _entry_points(PROVIDER_ENTRY_POINT_GROUP)]
    for ep, obj in loaded:
        _refuse_storage_requirement(ep.name, obj)
    for ep, obj in loaded:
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
                "file_permissions": "ok" if credentials.auth_source.path is not None else "absent",
                "fields": [
                    {"name": field, "source": credentials.source(field), "present": True}
                    for field in declaration.fields
                ],
            }
        )
    if as_json:
        return json.dumps({"providers": providers}) + "\n"
    lines = []
    for provider in providers:
        lines.append(str(provider["entry_point"]))
        if "file_permissions" in provider:
            lines.append(f"  file permissions: {provider['file_permissions']}")
        fields = provider.get("fields", [])
        assert isinstance(fields, list)
        for field in fields:
            lines.append(f"  {field['name']}  {field['source']}  {str(field['present']).lower()}")
    return "".join(line + "\n" for line in lines)
