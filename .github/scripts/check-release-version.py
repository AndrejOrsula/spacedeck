#!/usr/bin/env python3
"""Check that a release version names the resolved Cargo workspace."""

from __future__ import annotations

import argparse
import json
import sys


class MetadataError(ValueError):
    """The Cargo metadata does not satisfy the release contract."""


def _object(value, description):
    if not isinstance(value, dict):
        raise MetadataError(f"{description} must be an object")
    return value


def _string(value, description):
    if not isinstance(value, str) or not value:
        raise MetadataError(f"{description} must be a non-empty string")
    return value


def _list(value, description):
    if not isinstance(value, list):
        raise MetadataError(f"{description} must be an array")
    return value


def _workspace_packages(metadata):
    root = _object(metadata, "Cargo metadata")
    packages = _list(root.get("packages"), "Cargo metadata packages")
    member_ids = _list(root.get("workspace_members"), "Cargo metadata workspace_members")
    if not member_ids:
        raise MetadataError("Cargo metadata workspace_members is empty")

    package_by_id = {}
    for index, raw_package in enumerate(packages):
        package = _object(raw_package, f"Cargo metadata package {index}")
        package_id = _string(package.get("id"), f"Cargo metadata package {index} id")
        if package_id in package_by_id:
            raise MetadataError(f"duplicate Cargo package id {package_id!r}")
        package_by_id[package_id] = package

    normalized_member_ids = [
        _string(member_id, "Cargo metadata workspace member id") for member_id in member_ids
    ]
    if len(set(normalized_member_ids)) != len(normalized_member_ids):
        raise MetadataError("Cargo metadata workspace_members contains duplicate package ids")

    workspace = []
    for member_id in normalized_member_ids:
        try:
            package = package_by_id[member_id]
        except KeyError as error:
            raise MetadataError(
                f"workspace member {member_id!r} is missing from Cargo metadata packages"
            ) from error
        workspace.append(package)
    return workspace


def check_metadata(metadata, requested_version):
    """Validate metadata and return the resolved workspace package count."""
    requested_version = _string(requested_version, "requested release version")
    if requested_version != requested_version.strip():
        raise MetadataError("requested release version must not contain surrounding whitespace")

    workspace = _workspace_packages(metadata)
    versions = []
    for package in workspace:
        name = _string(package.get("name"), "workspace package name")
        version = _string(package.get("version"), f"workspace package {name} version")
        targets = _list(package.get("targets"), f"workspace package {name} targets")
        for index, raw_target in enumerate(targets):
            target = _object(raw_target, f"workspace package {name} target {index}")
            if not isinstance(target.get("name"), str) or not isinstance(
                target.get("kind"), list
            ):
                raise MetadataError(
                    f"workspace package {name} target {index} has malformed name or kind"
                )
        versions.append((name, version))
        if version != requested_version:
            raise MetadataError(
                f"workspace package {name!r} has version {version!r}; "
                f"requested release version is {requested_version!r}"
            )

    cli_packages = [package for package in workspace if package.get("name") == "spacedeck_cli"]
    if len(cli_packages) != 1:
        if not cli_packages:
            detail = "no workspace member named 'spacedeck_cli'"
        else:
            detail = f"found {len(cli_packages)} workspace members named 'spacedeck_cli'"
        raise MetadataError(f"release package check failed: {detail}")

    cli_package = cli_packages[0]
    has_binary = False
    for target in cli_package["targets"]:
        target_name = target["name"]
        kinds = target["kind"]
        if target_name == "spacedeck" and "bin" in kinds:
            has_binary = True
    if not has_binary:
        raise MetadataError("spacedeck_cli has no binary target named 'spacedeck'")

    return len(versions)


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--version",
        required=True,
        help="normalized release version (without a leading v)",
    )
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        raw_metadata = sys.stdin.read()
        try:
            metadata = json.loads(raw_metadata)
        except (json.JSONDecodeError, TypeError) as error:
            raise MetadataError(f"invalid Cargo metadata JSON: {error}") from error
        member_count = check_metadata(metadata, args.version)
    except (MetadataError, OSError, UnicodeError) as error:
        print(f"release version check failed: {error}", file=sys.stderr)
        return 2

    print(
        f"release version {args.version} matches {member_count} workspace members; "
        "spacedeck_cli provides bin spacedeck"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
