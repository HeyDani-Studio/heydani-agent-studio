"""Backward-compatible facade for modular `heydani_core` ACP modules (v1.1.44-nodegraph).

Re-exports the 5 modularized core layers:
  - `heydani_core.constants`: 12-Type `NODE_TYPE_CATALOG` (incl. `custom`), models, CLIs, 7-lang i18n.
  - `heydani_core.storage`: atomic `acp_workflows.json`/`acp_connectors.json`, `reload_workflows_from_disk`, notebooks.
  - `heydani_core.timers`: `delay=`/`at=HH:MM`, `unless-stopped`, sleeping-slot isolation, error watchdog.
  - `heydani_core.runners`: ACP CLI stdio client, Git helpers, HTTP connectors, `llm_fallback`.
  - `heydani_core.engine`: `HeyDaniACPManager` (aliased as `AcpOrchestrator` & `HeyDaniAcpOrchestrator`).

Preserves 100% live attribute / `unittest.mock.patch` / `delattr` compatibility across callers and tests.
"""

from __future__ import annotations

import sys as _sys
import types as _types

from . import constants as _constants_impl
from . import engine as _engine_impl
from . import hooks as _hooks_impl
from . import llm_fallback as _llm_impl
from . import mcp_client as _mcp_impl
from . import protocol as _protocol_impl
from . import runners as _runners_impl
from . import storage as _storage_impl
from . import security as _security_impl
from . import timers as _timers_impl

CORE_VERSION = "1.1.44"
CORE_ENGINE_VERSION = "1.1.44-nodegraph"


class _LiveCoreFacadeModule(_types.ModuleType):
    _targets: tuple[_types.ModuleType, ...]

    def __getattribute__(self, name: str):
        if name.startswith("__") or name == "_targets":
            return super().__getattribute__(name)
        targets = super().__getattribute__("_targets")
        for mod in targets:
            if name in vars(mod):
                return getattr(mod, name)
        return super().__getattribute__(name)

    def __setattr__(self, name: str, value) -> None:
        super().__setattr__(name, value)
        if name.startswith("__") or name == "_targets":
            return
        targets = super().__getattribute__("_targets")
        for mod in targets:
            if name in vars(mod):
                setattr(mod, name, value)

    def __delattr__(self, name: str) -> None:
        if name.startswith("__") or name == "_targets":
            super().__delattr__(name)
            return
        deleted = False
        if name in self.__dict__:
            super().__delattr__(name)
            deleted = True
        targets = super().__getattribute__("_targets")
        for mod in targets:
            if name in vars(mod):
                delattr(mod, name)
                deleted = True
        if not deleted:
            raise AttributeError(f"module {self.__name__!r} has no attribute {name!r}")

    def __dir__(self) -> list[str]:
        names = set(super().__dir__())
        for mod in super().__getattribute__("_targets"):
            names.update(k for k in vars(mod).keys() if not k.startswith("__"))
        return sorted(names)


_TARGETS = (
    _engine_impl,
    _runners_impl,
    _timers_impl,
    _storage_impl,
    _constants_impl,
    _llm_impl,
    _mcp_impl,
    _protocol_impl,
    _security_impl,
    _hooks_impl,
)

_facade = _LiveCoreFacadeModule(__name__, __doc__)
_types.ModuleType.__setattr__(_facade, "__file__", __file__)
_types.ModuleType.__setattr__(_facade, "__package__", __package__)
_types.ModuleType.__setattr__(_facade, "__spec__", __spec__)
_types.ModuleType.__setattr__(_facade, "__loader__", globals().get("__loader__"))
_types.ModuleType.__setattr__(_facade, "_targets", _TARGETS)
_types.ModuleType.__setattr__(_facade, "CORE_VERSION", CORE_VERSION)
_types.ModuleType.__setattr__(_facade, "CORE_ENGINE_VERSION", CORE_ENGINE_VERSION)
for _m in reversed(_TARGETS):
    for _k, _v in vars(_m).items():
        if not _k.startswith("__"):
            _types.ModuleType.__setattr__(_facade, _k, _v)
_types.ModuleType.__setattr__(
    _facade,
    "__all__",
    sorted(
        {
            "CORE_VERSION",
            "CORE_ENGINE_VERSION",
            *(k for _m in _TARGETS for k in vars(_m).keys() if not k.startswith("__")),
        }
    ),
)
_sys.modules[__name__] = _facade
