"""Configuration management for abx-dl.

``config.env`` stores only user-provided values. Runtime-derived values are
kept in the event bus for the active run.
"""

import asyncio
import json
import os
import re
import tempfile
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self, cast
from collections.abc import Mapping

from abxpkg.config import default_abxpkg_lib_dir, load_dotenv_values, resolve_env_projection
from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from platformdirs import user_config_path

from .catalog import PluginCatalog, PluginConfigResolver
from .models import Plugin, PluginConfig, PluginEnv, RequiredBinary
from abx_plugins.plugins.base import utils as plugin_utils

if TYPE_CHECKING:
    from abxbus import EventBus


class BootstrapConfig(BaseSettings):
    """Minimal settings needed to locate config files before full settings load."""

    CONFIG_DIR: Path = Field(default_factory=lambda: user_config_path("abx"))
    DATA_DIR: Path = Field(default_factory=Path.cwd)

    model_config = SettingsConfigDict(
        env_prefix="",
        extra="allow",
        validate_default=True,
    )


BOOTSTRAP_CONFIG = BootstrapConfig()

# Paths
CONFIG_DIR = BOOTSTRAP_CONFIG.CONFIG_DIR
CONFIG_FILE = CONFIG_DIR / "config.env"
DATA_DIR = BOOTSTRAP_CONFIG.DATA_DIR


@lru_cache(maxsize=1)
def _default_tmp_dir() -> Path:
    """Create the process-local fallback temp dir only if config asks for it."""
    return Path(tempfile.mkdtemp(prefix="abx-dl-"))


@lru_cache(maxsize=1)
def _conditional_defaults() -> dict[str, dict[str, Any]]:
    # Bootstrap needs these settings before individual hooks are selected.
    # Cache only declarations so a new run can use a different environment.
    return {key: prop for key, prop in PluginCatalog.discover().properties.items() if "x-default-if" in prop}


class GlobalConfig(BaseSettings):
    """Global abx-dl config backed by pydantic-settings."""

    CONFIG_DIR: Path = Field(default_factory=lambda: BOOTSTRAP_CONFIG.CONFIG_DIR)
    DATA_DIR: Path = Field(default_factory=lambda: BOOTSTRAP_CONFIG.DATA_DIR)
    ABX_RUNTIME: str = "abx-dl"
    DRY_RUN: bool = False
    ABXPKG_NO_CACHE: bool = False
    TIMEOUT: int = 60
    USER_AGENT: str = Field(default="", description="HTTP and browser user agent override. Leave empty to use the saved browser identity.")
    CHECK_SSL_VALIDITY: bool = True
    COOKIES_FILE: str = ""
    ABXPKG_LIB_DIR: Path | None = None
    PERSONAS_DIR: Path | None = None
    CRAWL_DIR: Path | None = None
    SNAP_DIR: Path | None = None
    TMP_DIR: Path | None = None

    model_config = SettingsConfigDict(
        env_prefix="",
        env_file=CONFIG_FILE,
        extra="allow",
        validate_default=True,
    )

    def __init__(self, **values: Any) -> None:
        values.setdefault("_env_file", BootstrapConfig().CONFIG_DIR / "config.env")
        super().__init__(**values)

    @model_validator(mode="before")
    @classmethod
    def resolve_plugin_overrides(cls, values: dict[str, Any]) -> dict[str, Any]:
        # BaseSettings lowercases extra config.env keys and ignores their process
        # environment overrides. Preserve the same precedence as declared fields.
        values = dict(values)
        for key in _conditional_defaults():
            if key in os.environ:
                values.setdefault(key, os.environ[key])
            if key.lower() in values:
                values.setdefault(key, values.pop(key.lower()))
        return values

    @model_validator(mode="after")
    def resolve_plugin_defaults(self) -> Self:
        # Keep defaults out of model_fields_set so only explicit settings are
        # replayed through x-fallback.
        extra = self.model_extra
        assert extra is not None
        for key, prop in _conditional_defaults().items():
            value = extra.get(key, plugin_utils.resolve_config_default(prop))
            extra[key] = json.dumps(value) if isinstance(value, bool) else value
        return self

    @field_validator(
        "ABXPKG_LIB_DIR",
        "PERSONAS_DIR",
        "CRAWL_DIR",
        "SNAP_DIR",
        "TMP_DIR",
        mode="before",
    )
    @classmethod
    def empty_optional_path_to_none(cls, value: Any) -> Any:
        """Treat empty optional runtime path settings as unset, not as cwd."""
        if isinstance(value, str) and value.strip() == "":
            return None
        return value

    @model_validator(mode="after")
    def derive_runtime_paths(self) -> Self:
        """Fill runtime path defaults from CONFIG_DIR / DATA_DIR once, centrally."""
        if self.ABXPKG_LIB_DIR is None:
            self.ABXPKG_LIB_DIR = default_abxpkg_lib_dir()
        if self.PERSONAS_DIR is None:
            self.PERSONAS_DIR = self.CONFIG_DIR / "personas"
        if self.CRAWL_DIR is None:
            self.CRAWL_DIR = self.DATA_DIR
        if self.SNAP_DIR is None:
            self.SNAP_DIR = self.DATA_DIR
        if self.TMP_DIR is None:
            self.TMP_DIR = _default_tmp_dir()
        return self

    def __getitem__(self, key: str) -> Any:
        if key in type(self).model_fields:
            return self.__dict__[key]
        if self.__pydantic_extra__ and key in self.__pydantic_extra__:
            return self.__pydantic_extra__[key]
        raise KeyError(key)

    def __contains__(self, key: str) -> bool:
        return key in type(self).model_fields or bool(self.__pydantic_extra__ and key in self.__pydantic_extra__)


@lru_cache(maxsize=1)
def _global_config() -> GlobalConfig:
    return GlobalConfig()


@dataclass(frozen=True)
class RuntimeConfig:
    user: GlobalConfig
    derived: dict[str, Any]


def _config_file(settings: GlobalConfig | None = None) -> Path:
    runtime_settings = settings or _global_config()
    return runtime_settings.CONFIG_DIR / "config.env"


def ensure_default_persona_dir() -> Path:
    """Ensure the default persona directory exists and return its path."""
    default_persona_dir = cast(Path, _global_config().PERSONAS_DIR) / "Default"
    default_persona_dir.mkdir(parents=True, exist_ok=True)
    return default_persona_dir


def _load_env_file(path: Path) -> dict[str, str]:
    """Load key=value records from an env-style file."""
    return load_dotenv_values(path)


def _write_env_file(path: Path, config: dict[str, str]) -> None:
    """Write env-style config back to disk in stable key order."""
    lines = [
        f"{k}={v if re.fullmatch(r'[A-Za-z0-9_./:@+-]+', v) else json.dumps(v, ensure_ascii=False)}" for k, v in sorted(config.items())
    ]
    contents = ("\n".join(lines) + "\n") if lines else ""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as tmp:
        tmp.write(contents)
        tmp_path = Path(tmp.name)
    if os.geteuid() == 0:
        # Docker builds and init hooks may run as root, but the config dir is
        # prepared for the runtime user. Keep root-created cache files usable by
        # the later non-root process instead of requiring a Dockerfile cleanup.
        try:
            parent_stat = path.parent.stat()
            puid, pgid = parent_stat.st_uid, parent_stat.st_gid
        except OSError:
            puid = pgid = 0
        if puid and pgid:
            try:
                os.chown(tmp_path, puid, pgid)
            except PermissionError:
                pass
    os.replace(tmp_path, path)


def is_path_like_env_value(value: Any) -> bool:
    """Return True when a config/env value names a filesystem path."""
    text = str(value or "").strip()
    return bool(text) and (text.startswith(("~/", "./", "/")) or "/" in text or "\\" in text)


def _load_plugin_config_model(
    plugin: Plugin,
    *,
    user_env: GlobalConfig | Mapping[str, Any] | None = None,
    derived_env: GlobalConfig | Mapping[str, Any] | None = None,
    hydrate_user_agent: bool = True,
) -> Any:
    """Resolve one plugin's typed config model from the final effective env.

    ``x-fallback`` should see the same effective values hooks see, so derived
    ``*_BINARY`` cache is overlaid here before schema resolution.
    """
    if isinstance(user_env, BaseSettings):
        global_config = user_env.model_dump(mode="json")
        explicit_config_keys = set(user_env.model_fields_set)
    elif user_env is None:
        settings = GlobalConfig()
        global_config = settings.model_dump(mode="json")
        explicit_config_keys = set(settings.model_fields_set)
    else:
        global_config = dict(user_env)
        default_config = GlobalConfig.__pydantic_validator__.validate_python({}).model_dump(mode="json")
        explicit_config_keys = {
            key for key, value in global_config.items() if key not in GlobalConfig.model_fields or value != default_config.get(key)
        }
        config_dir = Path(global_config.get("CONFIG_DIR") or BOOTSTRAP_CONFIG.CONFIG_DIR)
        explicit_config_keys.update(_load_env_file(config_dir / "config.env"))
    for key, value in list(global_config.items()):
        if key in GlobalConfig.model_fields:
            continue
        if isinstance(value, (dict, list)):
            global_config[key] = dump_to_dotenv_format(value)
    if derived_env:
        if isinstance(derived_env, BaseSettings):
            derived_keys = set(derived_env.model_fields_set)
            if derived_env.__pydantic_extra__:
                derived_keys.update(derived_env.__pydantic_extra__)
            effective_derived_env = {key: value for key, value in derived_env.model_dump(mode="json").items() if key in derived_keys}
        else:
            effective_derived_env = dict(derived_env)
        explicit_config_keys.update(effective_derived_env)
        for key, value in effective_derived_env.items():
            if key in os.environ:
                continue
            if value is None:
                continue
            if key in {"DATA_DIR", "CRAWL_DIR", "SNAP_DIR"} and global_config.get(key) != value:
                continue
            if key.endswith("_BINARY"):
                user_value = str(global_config.get(key, "")).strip()
                if user_value and is_path_like_env_value(user_value):
                    continue
            global_config[key] = value
    explicit_user_config = {
        key: dump_to_dotenv_format(value) for key, value in global_config.items() if key in explicit_config_keys and value is not None
    }
    # Keep the two sources separate so an environment alias can also beat a
    # canonical saved key. The runner has already selected its concrete paths
    # for this process, including the installation root for projected binaries.
    environ = dict(os.environ)
    runtime_keys = {
        "ABX_RUNTIME",
        "ABXPKG_LIB_DIR",
        "CRAWL_DIR",
        "SNAP_DIR",
        "DATA_DIR",
        "TMP_DIR",
        "PERSONAS_DIR",
        "ACTIVE_PERSONA",
        "EXTRA_CONTEXT",
    }
    for key, value in explicit_user_config.items():
        if key in runtime_keys:
            environ[key] = value
        elif global_config.get("ABX_RUNTIME") == "archivebox":
            # ArchiveBox resolves settings before applying snapshot permissions
            # and staging the persona. A standalone saved False carries no such
            # access decision and must still yield to an environment override.
            if key in {plugin.enabled_key, "COOKIES_FILE", "AUTH_STORAGE_FILE"} or key.endswith("_COOKIES_FILE"):
                environ[key] = value
    config_path = plugin.path / "config.json"
    if not config_path.exists():
        return PluginEnv()
    resolved_config = plugin_utils.load_config(
        config_path,
        global_config=global_config,
        user_config=explicit_user_config,
        environ=environ,
        hydrate_binaries=False,
        hydrate_user_agent=hydrate_user_agent,
    )
    return resolved_config


def get_explicit_user_env(catalog: PluginCatalog | None = None) -> dict[str, Any]:
    """Load only user-owned values from config.env.

    Runtime defaults remain available through ``GlobalConfig`` but must not be
    replayed as explicit inputs, because explicit inputs propagate through
    plugin ``x-fallback`` chains.
    """
    saved = _load_env_file(_config_file())
    if not saved:
        return {}
    # The CLI replays these values as explicit settings, which would otherwise
    # outrank the environment. Limit the result to file keys so unrelated
    # environment variables never enter MachineEvent history.
    for key, prop in (catalog or PluginCatalog.discover()).properties.items():
        aliases = prop.get("x-aliases", ())
        if not aliases or (key not in saved and not any(alias in saved for alias in aliases)):
            continue
        saved[key], _, _ = plugin_utils._lookup_raw_value([key, *aliases], environ=os.environ, user_config=saved)
        for alias in aliases:
            saved.pop(alias, None)
    return {key: plugin_utils._parse_config_value(os.environ.get(key, value)) for key, value in saved.items()}


async def get_config(bus: "EventBus | None" = None, *, include_derived: bool = True) -> RuntimeConfig:
    """Return the current runtime config state from one canonical derivation path.

    ``MachineEvent`` history is returned newest-first by ``bus.filter()``, so
    state replay must apply it oldest-to-newest. ``derived`` intentionally stays
    sparse: it only contains runtime-emitted cache values like resolved binaries,
    never default-filled ``GlobalConfig`` paths.
    """
    if bus is None:
        user_config = GlobalConfig()
        return RuntimeConfig(user=user_config, derived={})

    # File/env configuration and subprocess commands do not need an event bus.
    # Build event validators only when replaying an actual bus's config history.
    from .events import MachineEvent

    current_user_config: dict[str, Any] = {}
    current_derived_config: dict[str, Any] = {}
    for candidate in reversed(await bus.filter(MachineEvent, past=True)):
        target_config = current_derived_config if candidate.config_type == "derived" else current_user_config
        if candidate.config is not None:
            if candidate.config_type == "derived" and not include_derived:
                continue
            target_config.update(candidate.config)
            continue
        key = candidate.key.removeprefix("config/")
        if not key:
            continue
        if candidate.config_type == "derived" and not include_derived:
            continue
        if candidate.method == "update":
            target_config[key] = candidate.value
            continue
        if candidate.method == "unset":
            target_config.pop(key, None)
    if not include_derived:
        current_derived_config = {}
    return RuntimeConfig(user=GlobalConfig(**current_user_config), derived=current_derived_config)


async def get_plugin_env(
    bus: "EventBus | None",
    *,
    plugin: Plugin,
    run_output_dir: Path,
    include_derived: bool = True,
    extra_context: dict[str, Any] | None = None,
    config: RuntimeConfig | None = None,
) -> PluginEnv:
    """Build the flat runtime env model for one plugin on the current bus.

    User config stays authoritative. Derived config is only overlaid here for
    recoverable runtime cache such as resolved ``*_BINARY`` paths.
    """
    runtime_config = config or await get_config(bus, include_derived=include_derived)
    # Browser identity hydration reads saved metadata, which may live on a
    # remote archive. Keep that filesystem wait off the shared event loop so
    # unrelated hook stdout, result projection, and cleanup keep progressing.
    plugin_config = await asyncio.to_thread(
        _load_plugin_config_model,
        plugin,
        user_env=runtime_config.user,
        derived_env=runtime_config.derived if include_derived else None,
    )
    runtime = PluginEnv.from_config(plugin_config, run_output_dir=run_output_dir, extra_context=extra_context)
    # Shared resources such as Chrome need the concrete selection flags for
    # other plugins too, so cached extensions cannot bypass disabled plugins.
    # Preserve this snapshot's user configuration, not ambient bus state.
    existing_keys = set(runtime.model_dump())
    for key, value in runtime_config.user.model_dump(mode="json").items():
        if key.endswith("_ENABLED") and key not in existing_keys:
            if runtime_config.user.ABX_RUNTIME != "archivebox" and key in os.environ:
                continue
            setattr(runtime, key, value)
    return runtime


def get_initial_env(*keys: str, resolver: PluginConfigResolver | None = None) -> dict[str, Any]:
    """Load persisted user config before a bus exists.

    This is bootstrap-only state from ``config.env``.
    """
    settings = _global_config()
    all_config = dict(settings.model_dump(mode="json"))
    global_config = {key: all_config[key] for key in (*GLOBAL_DEFAULT_KEYS, *_conditional_defaults()) if key in all_config}
    if resolver is None:
        flat_config = {**global_config, **get_explicit_user_env()}
        if keys:
            return {k: flat_config.get(k) for k in keys}
        return dict(sorted(flat_config.items()))

    result: dict[str, dict[str, Any]] = {"GLOBAL": dict(sorted(global_config.items()))}
    resolved_plugins = resolver.resolve(
        global_config=global_config,
        user_config=_load_env_file(_config_file(settings)),
        environ=os.environ,
    )
    for plugin_name in sorted(resolver.catalog):
        plugin_config = resolved_plugins[plugin_name] if plugin_name in resolved_plugins else {}
        if plugin_config:
            result[f"plugins/{plugin_name}"] = plugin_config

    if keys:
        flat = {}
        alias_map = {key: resolver.canonical_key(key) for key in keys}
        for section_config in result.values():
            for k in keys:
                canonical_key = alias_map[k]
                if canonical_key in section_config:
                    flat[k] = section_config[canonical_key]
        return flat

    return result


def set_user_config(resolver: PluginConfigResolver | None = None, **kwargs: Any) -> dict[str, Any]:
    """Validate and persist user-owned config updates into ``config.env``."""
    settings = _global_config()
    config_file = _config_file(settings)
    config_file.parent.mkdir(parents=True, exist_ok=True)

    # Load existing user config
    config = _load_env_file(config_file)
    global_config = {key: value for key, value in dict(settings.model_dump(mode="json")).items() if key in GLOBAL_DEFAULT_KEY_SET}

    # Resolve aliases and update values (store as JSON)
    saved: dict[str, Any] = {}
    for key, value in kwargs.items():
        canonical_key = resolver.canonical_key(key) if resolver is not None else key
        validated_value: Any = None

        if canonical_key in GLOBAL_DEFAULT_KEY_SET or canonical_key in _conditional_defaults():
            validated_value = GlobalConfig(**{canonical_key: value}).model_dump(mode="json")[canonical_key]
        else:
            if resolver is None:
                raise KeyError(f"Unknown config key: {canonical_key}")

            validation_user_config = dict(config)
            validation_user_config[canonical_key] = value if isinstance(value, str) else json.dumps(value)
            resolved_plugins = resolver.resolve(
                global_config=global_config,
                user_config=validation_user_config,
                environ={},
            )
            plugin_value_found = False
            for plugin_config in resolved_plugins.values():
                if canonical_key in plugin_config:
                    validated_value = plugin_config[canonical_key]
                    plugin_value_found = True
                    break
            if not plugin_value_found:
                raise KeyError(f"Unknown config key: {canonical_key}")

        config[canonical_key] = validated_value if isinstance(validated_value, str) else json.dumps(validated_value)
        saved[canonical_key] = validated_value

    _write_env_file(config_file, config)
    _global_config.cache_clear()

    return saved


def unset_user_config(*keys: str) -> list[str]:
    """Remove user config keys from the platformdirs abx config.env if present."""
    if not keys:
        return []

    config_file = _config_file()
    config = _load_env_file(config_file)
    removed: list[str] = []
    for key in keys:
        if key in config:
            removed.append(key)
            config.pop(key, None)

    _write_env_file(config_file, config)
    _global_config.cache_clear()
    return removed


GLOBAL_DEFAULT_KEYS = (
    "DATA_DIR",
    "ABX_RUNTIME",
    "DRY_RUN",
    "ABXPKG_NO_CACHE",
    "TIMEOUT",
    "USER_AGENT",
    "CHECK_SSL_VALIDITY",
    "COOKIES_FILE",
    "ABXPKG_LIB_DIR",
    "PERSONAS_DIR",
    "CRAWL_DIR",
    "SNAP_DIR",
    "TMP_DIR",
)
GLOBAL_DEFAULT_KEY_SET = frozenset(GLOBAL_DEFAULT_KEYS)
ENV_PLACEHOLDER_RE = re.compile(r"\{([A-Z][A-Z0-9_]*)\}")


def load_plugin_schema(plugin_dir: Path) -> dict[str, Any]:
    """Load the raw ``properties`` schema block from one plugin's config.json."""
    config_file = plugin_dir / "config.json"
    if not config_file.exists():
        return {}

    schema = PluginConfig.model_validate_json(config_file.read_text())
    return schema.properties


def managed_binary_projection_target(path: Path, lib_dir: Path) -> str | None:
    if path.parent != lib_dir / "env" / "bin":
        return None
    target = resolve_env_projection(path)
    return target if target != str(path) else None


def get_required_binary_requests(
    plugin: Plugin,
    binaries: list[RequiredBinary],
    *,
    overrides: GlobalConfig | Mapping[str, Any] | None = None,
    derived_overrides: GlobalConfig | Mapping[str, Any] | None = None,
    run_output_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Hydrate one plugin's ``required_binaries`` into BinaryRequest payloads."""
    if not binaries:
        return []
    keys = {key for spec in binaries for key in ENV_PLACEHOLDER_RE.findall(spec.model_dump_json())}

    # An embedder can supply all the resolved strings a declaration uses.
    # Keep raw input, interpolation, aliases and derived settings on the
    # schema resolver. The library root also controls launcher selection.
    def resolved_string(key: str) -> bool:
        prop = plugin.config.properties.get(key, {})
        value = overrides.get(key) if isinstance(overrides, Mapping) else None
        return (
            prop.get("type") == "string"
            and key not in GlobalConfig.model_fields
            and isinstance(value, str)
            and "{" not in value
            and os.environ.get(key, value) == value
            and not any(alias in os.environ for alias in prop.get("x-aliases", ()))
        )

    if (
        isinstance(overrides, Mapping)
        and not derived_overrides
        and overrides.get("ABXPKG_LIB_DIR")
        and all(resolved_string(key) for key in keys - {"ABXPKG_LIB_DIR"})
    ):
        env = request_env = {key: str(overrides[key]) for key in keys | {"ABXPKG_LIB_DIR"}}
    else:
        hydrate_user_agent = any(
            key == "USER_AGENT" or plugin.config.properties.get(key, {}).get("x-fallback") == "USER_AGENT" for key in keys
        )
        plugin_config = _load_plugin_config_model(
            plugin,
            user_env=overrides,
            derived_env=derived_overrides,
            hydrate_user_agent=hydrate_user_agent,
        )
        env = PluginEnv.from_config(
            plugin_config,
            run_output_dir=run_output_dir or Path.cwd(),
        ).to_env()
        # Names must retain the user's selection even when derived provider paths
        # hydrate the install arguments. Without derived values these environments
        # are identical: resolving the schema/settings twice adds work to every
        # install and version diagnostic without changing a request.
        request_env = env
        if derived_overrides:
            request_config = _load_plugin_config_model(plugin, user_env=overrides, hydrate_user_agent=hydrate_user_agent)
            request_env = PluginEnv.from_config(
                request_config,
                run_output_dir=run_output_dir or Path.cwd(),
            ).to_env()
    requests: list[dict[str, Any]] = []
    for spec in binaries:
        record = spec.model_dump(mode="json", exclude_none=True)
        name_template = record.get("name")

        def hydrate(value: Any, source_env: dict[str, str]) -> Any:
            if isinstance(value, str):
                return ENV_PLACEHOLDER_RE.sub(
                    lambda match: source_env[match.group(1)],
                    value,
                )
            if isinstance(value, list):
                return [hydrate(item, source_env) for item in value]
            if isinstance(value, dict):
                return {key: hydrate(nested_value, source_env) for key, nested_value in value.items()}
            return value

        record = hydrate(record, env)
        if isinstance(name_template, str):
            name = hydrate(name_template, request_env)
            if lib_dir := request_env.get("ABXPKG_LIB_DIR"):
                path = Path(name)
                # The host can persist a projected launcher between runs.
                # It must not pin the next install to the version it replaced.
                selector = ENV_PLACEHOLDER_RE.fullmatch(name_template)
                key = selector.group(1) if selector else ""
                default = plugin.config.properties.get(key, {}).get("default")
                # ArchiveBox can save a managed launcher directly when the
                # fallback provider has no env/bin alias. Re-resolve only
                # package-owned launchers matching the declared command.
                # A process override or an external path remains authoritative.
                managed = (
                    path.is_relative_to(lib_dir)
                    and path.name == default
                    and (
                        path.relative_to(lib_dir).match("uv/packages/*/venv/bin/*")
                        or path.relative_to(lib_dir).match("pnpm/packages/*/node_modules/.bin/*")
                    )
                )
                if os.environ.get(key) != name and (managed or managed_binary_projection_target(path, Path(lib_dir))):
                    name = path.name
            record["name"] = name
        requests.append(record)
    return requests


def dump_to_dotenv_format(value: Any) -> str:
    """Serialize value to string for environment variable."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "True" if value else "False"
    elif isinstance(value, (list, dict)):
        return json.dumps(value)
    return str(value)
