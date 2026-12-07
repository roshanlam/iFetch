"""The few things worth remembering between runs, so nobody has to retype them.

``ifetch setup`` writes the Apple Account email (and region, when it is not the
default) to a small JSON file. Every command then behaves as if
``ICLOUD_EMAIL`` had been exported, without anyone editing a shell profile.
An explicit ``--email`` or a real environment variable always wins.

No secret is ever stored here. The password lives in the system keyring.
"""

from __future__ import annotations

import json
import os
import ssl
from pathlib import Path
from typing import Any, Dict, Optional


def config_path() -> Path:
    override = os.environ.get("IFETCH_CONFIG")
    if override:
        return Path(override).expanduser()
    base = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")
    return Path(base) / "ifetch" / "config.json"


def load() -> Dict[str, Any]:
    try:
        data = json.loads(config_path().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def save(**values: Optional[str]) -> Path:
    """Merge ``values`` into the file; a value of ``None`` removes the key."""
    data = load()
    for key, value in values.items():
        if value is None:
            data.pop(key, None)
        else:
            data[key] = value
    path = config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    return path


def apply_defaults(env: Optional[Dict[str, str]] = None) -> None:
    """Make remembered settings visible to every command, and make TLS work.

    Called once at each entry point, before arguments are parsed.
    """
    environ = os.environ if env is None else env
    saved = load()
    for key, variable in (("email", "ICLOUD_EMAIL"), ("region", "ICLOUD_REGION")):
        value = saved.get(key)
        if isinstance(value, str) and value and not environ.get(variable):
            environ[variable] = value
    ensure_certificates(environ)


def ensure_certificates(env: Optional[Dict[str, str]] = None) -> None:
    """Point Python at a certificate bundle when it shipped without one.

    The python.org macOS installer leaves the default trust store empty until
    a separate "Install Certificates" step is run. Most of iFetch never
    notices, because ``requests`` carries its own bundle, but the part of
    sign-in that asks Apple to send a code opens its own TLS connection and
    fails with CERTIFICATE_VERIFY_FAILED. Using the bundle that is already
    installed alongside ``requests`` fixes that without asking anything of
    the user.
    """
    environ = os.environ if env is None else env
    if environ.get("SSL_CERT_FILE") or environ.get("SSL_CERT_DIR"):
        return
    paths = ssl.get_default_verify_paths()
    if (paths.cafile and os.path.exists(paths.cafile)) or (paths.capath and os.path.isdir(paths.capath) and os.listdir(paths.capath)):
        return
    try:
        import certifi
    except ImportError:
        return
    environ["SSL_CERT_FILE"] = certifi.where()
