"""Resolve split Rafter pins and update both locked benchmark workspaces."""
from pathlib import Path
import json
import re
import shutil
import subprocess
import tempfile
import tomllib

from .evidence import ROOT

REPOSITORY = "https://github.com/zraftz/rafter.git"
COMPONENT_PACKAGES = {
    "rafter": ("rafter",),
    "rafter-runtime": ("rafter-crc32", "rafter-runtime", "rafter-runtime-api", "rafter-storage"),
    "rafter-app": ("rafter-app", "rafter-service"),
    "rafter-transport": ("rafter-codec", "rafter-transport-tls"),
    "rafter-multiraft": ("rafter-multiraft",),
}
MANIFESTS = ("adapters/rafter/Cargo.toml", "crates/common/Cargo.toml", "microbench/Cargo.toml")
LOCKS = ("Cargo.lock", "microbench/Cargo.lock")
SELECTION_FILES = (*MANIFESTS, *LOCKS, "implementations.lock.json")
REGISTRY_SOURCE = "registry+https://github.com/rust-lang/crates.io-index"
COMPARISON_VERSIONS = {"raft": "0.7.0", "openraft": "0.9.24"}
COMPARISON_MANIFESTS = {
    "adapters/raft-rs/Cargo.toml": {"raft": {"prost-codec"}},
    "adapters/openraft/Cargo.toml": {"openraft": {"storage-v2", "serde"}},
    "microbench/Cargo.toml": {
        "raft": {"prost-codec"},
        "openraft": {"storage-v2"},
    },
}


def capture_rafter_selection(*, root: Path | None = None) -> dict[str, bytes]:
    """Capture only the tracked files changed by Rafter dependency selection."""
    repository = root or ROOT
    return {name: (repository / name).read_bytes() for name in SELECTION_FILES}


def restore_rafter_selection(
    captured: dict[str, bytes], *, root: Path | None = None
) -> None:
    """Restore an exact captured selection and invalidate now-stale receipts."""
    if set(captured) != set(SELECTION_FILES):
        raise ValueError("captured Rafter selection has an unexpected file inventory")
    repository = root or ROOT
    for receipt in ("dist/build.json", "dist/microbench/build.json"):
        (repository / receipt).unlink(missing_ok=True)
    for name in SELECTION_FILES:
        (repository / name).write_bytes(captured[name])
    pins = json.loads((repository / "implementations.lock.json").read_text())
    check_resolution(repository, pins["rafter"])


def resolve_ref(ref: str, cache: Path) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,199}", ref) or ".." in ref or "//" in ref:
        raise ValueError("Rafter ref must be a branch, tag, or full commit SHA")
    cache.parent.mkdir(parents=True, exist_ok=True)
    if not cache.exists():
        subprocess.run(["git", "init", "--bare", str(cache)], check=True, capture_output=True)
    git = ["git", "-c", "core.hooksPath=/dev/null", "--git-dir", str(cache)]
    subprocess.run([*git, "fetch", "--depth=1", "--no-tags", REPOSITORY, ref], check=True, timeout=180)
    sha = subprocess.check_output([*git, "rev-parse", "FETCH_HEAD^{commit}"], text=True).strip()
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("Rafter ref did not resolve to a full commit SHA")
    if re.fullmatch(r"[0-9a-fA-F]{40}", ref) and sha != ref.lower():
        raise ValueError("fetched Rafter commit does not match the requested SHA")
    return sha


def package_pins(components: dict) -> dict:
    if set(components) != set(COMPONENT_PACKAGES):
        raise ValueError("expected the five Rafter component repositories")
    packages = {}
    for component, names in COMPONENT_PACKAGES.items():
        pin = components[component]
        url = f"https://github.com/zraftz/{component}.git"
        if (
            pin.get("url") != url
            or not re.fullmatch(r"[0-9a-f]{40}", pin.get("rev", ""))
            or sorted(pin.get("packages", [])) != sorted(names)
        ):
            raise ValueError(f"invalid split-stack pin: {component}")
        packages.update((name, pin) for name in names)
    return packages


def load_selection(ref: str, previous: dict, cache: Path) -> dict:
    if ref.endswith(".json"):
        components = json.loads(Path(ref).read_text())
        components.pop("rafter-starter", None)
    else:
        components = {component: dict(pin) for component, pin in previous["components"].items()}
        components["rafter"]["rev"] = resolve_ref(ref, cache)
    kernel = package_pins(components)["rafter"]
    return {
        "git": kernel["url"],
        "rev": kernel["rev"],
        "requested_ref": ref,
        "components": components,
    }


def lock_source(pin: dict) -> str:
    return f"git+{pin['url']}?rev={pin['rev']}#{pin['rev']}"


def rewrite_manifest(content: str, packages: dict) -> str:
    def rewrite(match):
        package = match.group(1)
        pin = packages[package]
        return f'{package} = {{ git = "{pin["url"]}", rev = "{pin["rev"]}" }}'

    updated, count = re.subn(
        r"^(rafter(?:-[\w-]+)?)\s*=\s*\{ git = \"[^\"]+\", rev = \"[0-9a-f]{40}\" \}$",
        rewrite,
        content,
        flags=re.MULTILINE,
    )
    if not count:
        raise ValueError("manifest has no exact Rafter dependencies")
    return updated


def check_resolution(root: Path, selection: dict) -> None:
    packages = package_pins(selection["components"])
    kernel = packages["rafter"]
    if (selection["git"], selection["rev"]) != (kernel["url"], kernel["rev"]):
        raise ValueError("kernel identity differs from its component pin")
    for name in MANIFESTS:
        manifest = tomllib.loads((root / name).read_text())
        for package, spec in manifest["dependencies"].items():
            if package in packages:
                pin = packages[package]
                if (spec.get("git"), spec.get("rev")) != (pin["url"], pin["rev"]):
                    raise ValueError(f"Rafter manifest identity mismatch: {name}: {package}")
    for name, comparisons in COMPARISON_MANIFESTS.items():
        manifest = tomllib.loads((root / name).read_text())
        for package, features in comparisons.items():
            spec = manifest.get("dependencies", {}).get(package, {})
            if (
                not isinstance(spec, dict)
                or spec.get("version") != f"={COMPARISON_VERSIONS[package]}"
                or spec.get("default-features") is not False
                or set(spec.get("features", [])) != features
                or any(field in spec for field in ("git", "path", "registry", "package"))
            ):
                raise ValueError(f"comparison manifest identity mismatch: {name}: {package}")
    for name in LOCKS:
        resolved = tomllib.loads((root / name).read_text())["package"]
        rafter_packages = {p["name"] for p in resolved if p["name"] in packages}
        if not {"rafter", "rafter-runtime", "rafter-storage", "rafter-codec"} <= rafter_packages:
            raise ValueError(f"Rafter packages missing from {name}")
        if name == "microbench/Cargo.lock" and set(packages) - rafter_packages:
            raise ValueError(f"split-stack package coverage incomplete in {name}")
        for package in resolved:
            if package["name"] in packages and package.get("source") != lock_source(packages[package["name"]]):
                raise ValueError(f"Rafter lock identity mismatch: {name}: {package['name']}")
        for package, version in COMPARISON_VERSIONS.items():
            matches = [p for p in resolved if p["name"] == package]
            if (
                len(matches) != 1
                or matches[0]["version"] != version
                or matches[0].get("source") != REGISTRY_SOURCE
                or not re.fullmatch(r"[0-9a-f]{64}", matches[0].get("checksum", ""))
            ):
                raise ValueError(f"comparison dependency identity mismatch: {name}: {package}")


def select_rafter(ref: str) -> dict:
    pins = json.loads((ROOT / "implementations.lock.json").read_text())
    previous = pins["rafter"]
    check_resolution(ROOT, previous)
    cache = ROOT / ".cache"
    cache.mkdir(exist_ok=True)
    selected = load_selection(ref, previous, cache / "rafter-refs.git")
    packages = package_pins(selected["components"])
    # A mixed or unresolvable graph must not overwrite either locked workspace.
    with tempfile.TemporaryDirectory(prefix="rafter-selection-", dir=cache) as tmp:
        staging = Path(tmp)
        for folder in ("adapters", "crates", "microbench", ".cargo"):
            shutil.copytree(ROOT / folder, staging / folder,
                            ignore=shutil.ignore_patterns("target", "__pycache__"))
        for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
            shutil.copy2(ROOT / name, staging / name)
        for name in MANIFESTS:
            path = staging / name
            path.write_text(rewrite_manifest(path.read_text(), packages))
        for name in LOCKS:
            path = staging / name
            content = path.read_text()
            for component, pin in previous["components"].items():
                content = content.replace(lock_source(pin), lock_source(selected["components"][component]))
            path.write_text(content)
        for name in ("Cargo.toml", "microbench/Cargo.toml"):
            command = ["cargo", "metadata", "--format-version", "1", "--manifest-path", name]
            try:
                subprocess.run([*command, "--locked"], cwd=staging, check=True, capture_output=True)
            except subprocess.CalledProcessError:
                subprocess.run(command, cwd=staging, check=True, stdout=subprocess.DEVNULL)
        check_resolution(staging, selected)
        pins["rafter"] = selected
        for receipt in ("dist/build.json", "dist/microbench/build.json"):
            (ROOT / receipt).unlink(missing_ok=True)
        for name in (*MANIFESTS, *LOCKS):
            shutil.copy2(staging / name, ROOT / name)
        (ROOT / "implementations.lock.json").write_text(json.dumps(pins, indent=2) + "\n")
    print(f"Rafter: {ref} -> {selected['rev']}", flush=True)
    return selected
