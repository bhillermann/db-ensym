"""Plugin settings, stored with QGIS's own settings store.

The database password is never written to QGIS's plain settings. It is either
kept in the QGIS authentication manager (encrypted), supplied through the
``NVRMAP_DB_PASSWORD`` environment variable or ``pgpass``, or typed in when a
run starts.
"""

import os
from dataclasses import dataclass, field

from qgis.core import QgsApplication, QgsAuthMethodConfig, QgsSettings

from .models import COLUMN_ROLES, PFI_TABLES, DbSettings, TableNames, default_columns

# Kept from the plugin's first release so existing settings survive the rename
# to NVOR-Mate.
GROUP = "db-nvrmap"
PASSWORD_ENV_VAR = "NVRMAP_DB_PASSWORD"

#: Where QGIS keeps its saved PostGIS connections.
QGIS_PG_CONNECTIONS_GROUP = "PostgreSQL/connections"

DEFAULT_GAIN_SCORE = 0.22
DEFAULT_HABITAT_SCORE = 0.4


@dataclass
class PluginSettings:
    """Everything the user can configure, apart from the password."""

    db: DbSettings = field(default_factory=DbSettings)
    authcfg: str = ""
    evc_path: str = ""
    project: str = ""
    collector: str = ""
    gain_score: float = DEFAULT_GAIN_SCORE
    habitat_score: float = DEFAULT_HABITAT_SCORE
    output_dir: str = ""
    add_to_map: bool = True
    save_to_file: bool = False
    tables: TableNames = field(default_factory=TableNames)
    columns: dict = field(default_factory=default_columns)


def _key(name):
    return f"{GROUP}/{name}"


def _text(settings, name, default=""):
    value = settings.value(_key(name), default)
    return default if value is None else str(value)


def _number(settings, name, default):
    try:
        return float(settings.value(_key(name), default))
    except (TypeError, ValueError):
        return float(default)


def _flag(settings, name, default):
    value = settings.value(_key(name), default)
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return bool(value)


def load_settings():
    """Read the plugin settings from QGIS.

    When a value has never been saved, the defaults come from the dataclasses
    in :mod:`models`, so a deployment's names only need changing in one place.
    """
    settings = QgsSettings()
    defaults = DbSettings()
    db = DbSettings(
        host=_text(settings, "db/host", defaults.host),
        port=int(_number(settings, "db/port", defaults.port)),
        database=_text(settings, "db/name", defaults.database),
        username=_text(settings, "db/user", defaults.username),
        service=_text(settings, "db/service", defaults.service),
    )
    default_tables = TableNames()
    tables = TableNames(
        **{
            key: _text(settings, f"tables/{key}", getattr(default_tables, key))
            for key in PFI_TABLES
        }
    )
    column_defaults = default_columns()
    columns = {
        key: _text(settings, f"columns/{key}", default)
        for key, default in column_defaults.items()
    }
    return PluginSettings(
        db=db,
        authcfg=_text(settings, "db/authcfg", ""),
        evc_path=_text(settings, "evc/path", ""),
        project=_text(settings, "attributes/project", ""),
        collector=_text(settings, "attributes/collector", ""),
        gain_score=_number(settings, "attributes/gain_score", DEFAULT_GAIN_SCORE),
        habitat_score=_number(
            settings, "attributes/habitat_score", DEFAULT_HABITAT_SCORE
        ),
        output_dir=_text(settings, "output/dir", ""),
        add_to_map=_flag(settings, "output/add_to_map", True),
        save_to_file=_flag(settings, "output/save_to_file", False),
        tables=tables,
        columns=columns,
    )


def save_settings(values):
    """Write the plugin settings to QGIS (the password is not included)."""
    settings = QgsSettings()
    settings.setValue(_key("db/host"), values.db.host)
    settings.setValue(_key("db/port"), int(values.db.port))
    settings.setValue(_key("db/name"), values.db.database)
    settings.setValue(_key("db/user"), values.db.username)
    settings.setValue(_key("db/service"), values.db.service)
    settings.setValue(_key("db/authcfg"), values.authcfg)
    settings.setValue(_key("evc/path"), values.evc_path)
    settings.setValue(_key("attributes/project"), values.project)
    settings.setValue(_key("attributes/collector"), values.collector)
    settings.setValue(_key("attributes/gain_score"), float(values.gain_score))
    settings.setValue(_key("attributes/habitat_score"), float(values.habitat_score))
    settings.setValue(_key("output/dir"), values.output_dir)
    settings.setValue(_key("output/add_to_map"), bool(values.add_to_map))
    settings.setValue(_key("output/save_to_file"), bool(values.save_to_file))
    for key in PFI_TABLES:
        settings.setValue(_key(f"tables/{key}"), getattr(values.tables, key))
    for key, _table, default, _label in COLUMN_ROLES:
        settings.setValue(_key(f"columns/{key}"), values.columns.get(key, default))
    settings.sync()


# -- PostgreSQL service file ---------------------------------------------
def service_file_paths():
    """The ``pg_service.conf`` locations libpq looks at, in order."""
    paths = []
    from_env = os.environ.get("PGSERVICEFILE")
    if from_env:
        paths.append(from_env)
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            paths.append(os.path.join(appdata, "postgresql", ".pg_service.conf"))
    else:
        paths.append(os.path.join(os.path.expanduser("~"), ".pg_service.conf"))
        paths.append("/etc/postgresql-common/pg_service.conf")
    return paths


def service_names():
    """Names of the services defined in the ``pg_service.conf`` files."""
    names = []
    for path in service_file_paths():
        try:
            with open(path, encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line.startswith("[") and line.endswith("]"):
                        name = line[1:-1].strip()
                        if name and name not in names:
                            names.append(name)
        except OSError:
            continue
    return names


# -- QGIS's own PostGIS connections ---------------------------------------
def qgis_postgres_connections():
    """Names of the PostGIS connections saved in QGIS."""
    settings = QgsSettings()
    settings.beginGroup(QGIS_PG_CONNECTIONS_GROUP)
    try:
        return sorted(settings.childGroups())
    finally:
        settings.endGroup()


def qgis_connection(name):
    """Return the stored parameters of a QGIS PostGIS connection.

    Keys are ``host``, ``port``, ``database``, ``username``, ``service`` and
    ``authcfg``; missing values come back as empty strings.
    """
    settings = QgsSettings()
    settings.beginGroup(f"{QGIS_PG_CONNECTIONS_GROUP}/{name}")
    try:
        stored = {key: settings.value(key) for key in settings.childKeys()}
    finally:
        settings.endGroup()

    connection = {}
    for key in ("host", "port", "database", "username", "service", "authcfg"):
        value = stored.get(key)
        connection[key] = "" if value is None else str(value)
    return connection


# -- password -------------------------------------------------------------
def _read_auth_password(authcfg):
    """Read the password stored under an auth config ID."""
    manager = QgsApplication.authManager()
    if manager is None:
        return None
    getter = getattr(manager, "getAuthenticationConfig", None) or getattr(
        manager, "loadAuthenticationConfig", None
    )
    if getter is None:
        return None
    auth_config = QgsAuthMethodConfig()
    try:
        if not getter(authcfg, auth_config):
            return None
    except Exception:  # pragma: no cover - defensive
        return None
    return auth_config.configMap().get("password") or None


def resolve_password(authcfg):
    """Return the password to use, or None if the user must be asked."""
    if authcfg:
        password = _read_auth_password(authcfg)
        if password:
            return password
    return os.environ.get(PASSWORD_ENV_VAR) or None


def store_password(label, username, password):
    """Store a password in the QGIS authentication manager.

    Returns the auth config ID. Raises ``RuntimeError`` with a user facing
    message when the manager cannot store it (for example no master password).
    """
    manager = QgsApplication.authManager()
    if manager is None or not manager.isEnabled():
        raise RuntimeError(
            "The QGIS authentication manager is not available. Set a master "
            f"password in QGIS first, or use the {PASSWORD_ENV_VAR} environment "
            "variable."
        )
    auth_config = QgsAuthMethodConfig("Basic")
    auth_config.setName(label)
    auth_config.setConfigMap({"username": username, "password": password})
    result = manager.storeAuthenticationConfig(auth_config, True)
    if isinstance(result, tuple):
        stored, authcfg = result
    else:
        stored, authcfg = bool(result), auth_config.id()
    if not stored or not authcfg:
        raise RuntimeError(
            "The QGIS authentication manager could not store the password."
        )
    return authcfg


def remove_password(authcfg):
    """Remove a stored password, ignoring failures."""
    if not authcfg:
        return
    manager = QgsApplication.authManager()
    if manager is None:
        return
    try:
        manager.removeAuthenticationConfig(authcfg)
    except Exception:  # pragma: no cover - best effort
        pass
