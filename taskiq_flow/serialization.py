"""
Custom serialization for scientific arrays (NumPy, XArray, Zarr).

This module provides optional support for serializing/deserializing these types
to/from JSON-compatible format using base64 encoding.

Security: Zarr objects (and legacy ``xarray_pickle`` payloads) go through
``pickle``. Unpickling data read back from Redis or SQLite executes code if
an attacker can write to that backend, so pickle is **disabled by default**.
Enable it only for trusted backends, with ``TASKIQ_FLOW_ALLOW_PICKLE=1`` or
:func:`set_allow_pickle`.
"""

import base64
import importlib
import importlib.util
import json
import logging
import os
import pickle
import sys
from typing import Any

logger = logging.getLogger(__name__)

_PICKLE_ENV_VAR = "TASKIQ_FLOW_ALLOW_PICKLE"
_allow_pickle = os.getenv(_PICKLE_ENV_VAR, "").strip().lower() in {"1", "true", "yes"}


class PickleDisabledError(ValueError):
    """Raised when a payload needs pickle while pickle is disabled."""


def set_allow_pickle(enabled: bool) -> None:
    """
    Allow or forbid pickle for Zarr / legacy XArray payloads.

    Only enable it when every storage backend (Redis, SQLite) is trusted:
    unpickling attacker-controlled data executes arbitrary code.
    """
    global _allow_pickle  # noqa: PLW0603
    _allow_pickle = enabled
    if enabled:
        logger.warning(
            "Pickle serialization enabled: only use trusted storage backends.",
        )


def is_pickle_allowed() -> bool:
    """Return whether pickle (de)serialization is currently allowed."""
    return _allow_pickle


def _require_pickle(kind: str) -> None:
    if not _allow_pickle:
        raise PickleDisabledError(
            f"{kind} payloads use pickle, which is disabled by default because "
            "unpickling data from a shared backend can execute arbitrary code. "
            f"If your storage is trusted, set {_PICKLE_ENV_VAR}=1 or call "
            "taskiq_flow.serialization.set_allow_pickle(True).",
        )


# Optional scientific libraries are NOT imported here: importing xarray
# (which pulls pandas) and zarr costs seconds at worker start-up. Encoding
# only checks sys.modules (an ndarray cannot exist unless numpy is already
# imported); decoding imports the library on demand.
HAS_NUMPY = importlib.util.find_spec("numpy") is not None
HAS_XARRAY = importlib.util.find_spec("xarray") is not None
HAS_ZARR = importlib.util.find_spec("zarr") is not None


class ScientificArrayEncoder(json.JSONEncoder):
    """JSON encoder that handles NumPy arrays, XArray objects, Zarr groups/arrays."""

    def default(self, obj: Any) -> Any:
        """Encode scientific objects into JSON-serializable structures."""
        np = sys.modules.get("numpy")
        if np is not None and isinstance(obj, np.ndarray):
            if obj.flags.writeable:
                obj = obj.copy()
            data = base64.b64encode(obj.tobytes()).decode("ascii")
            return {
                "__scientific_array__": True,
                "type": "numpy",
                "dtype": str(obj.dtype),
                "shape": obj.shape,
                "data": data,
            }
        xr = sys.modules.get("xarray")
        if xr is not None and isinstance(obj, (xr.Dataset, xr.DataArray)):
            # Serialize XArray to dict representation (no netcdf dependency)
            data_dict = obj.to_dict()
            return {
                "__scientific_array__": True,
                "type": "xarray_dict",
                "data": data_dict,
            }
        zarr = sys.modules.get("zarr")
        if zarr is not None and isinstance(obj, (zarr.Array, zarr.Group)):
            # Serialize Zarr objects using pickle as fallback (opt-in, see above)
            _require_pickle("Zarr")
            data = base64.b64encode(pickle.dumps(obj)).decode("ascii")
            return {
                "__scientific_array__": True,
                "type": "zarr",
                "data": data,
            }
        # Fallback: raise TypeError by delegating to base class
        return super().default(obj)


def scientific_array_hook(dct: Any) -> Any:
    """Object hook for JSON decoding to reconstruct scientific arrays."""
    if not isinstance(dct, dict):
        return dct
    if dct.get("__scientific_array__"):
        arr_type = dct.get("type")
        if arr_type == "numpy" and HAS_NUMPY:
            np = importlib.import_module("numpy")
            data = base64.b64decode(dct["data"])
            dtype = np.dtype(dct["dtype"])
            shape = dct["shape"]
            return np.frombuffer(data, dtype=dtype).reshape(shape)
        if arr_type == "xarray_dict" and HAS_XARRAY:
            xr = importlib.import_module("xarray")
            # Reconstruct XArray from dict representation
            data_dict = dct["data"]
            if "data_vars" in data_dict:
                return xr.Dataset.from_dict(data_dict)
            return xr.DataArray.from_dict(data_dict)
        if arr_type == "xarray_pickle" and HAS_XARRAY:
            # Deserialize XArray from pickle bytes (opt-in, see above)
            _require_pickle("XArray (pickle)")
            data = base64.b64decode(dct["data"])
            return pickle.loads(data)  # noqa: S301
        if arr_type == "zarr" and HAS_ZARR:
            # Deserialize Zarr objects using pickle (opt-in, see above)
            _require_pickle("Zarr")
            data = base64.b64decode(dct["data"])
            return pickle.loads(data)  # noqa: S301
    return dct


def dumps_scientific(obj: Any) -> str:
    """Serialize object to JSON string with scientific array support."""
    return json.dumps(obj, cls=ScientificArrayEncoder)


def dumps_scientific_lenient(obj: Any) -> str:
    """
    Like dumps_scientific, but store objects JSON cannot encode via ``str()``.

    Used where arbitrary task results are persisted (cache, tracking): a
    datetime or custom object must not make the write fail.
    """
    try:
        return dumps_scientific(obj)
    except PickleDisabledError:
        raise
    except TypeError:
        return json.dumps(obj, default=str)


def loads_scientific(s: str) -> Any:
    """Deserialize JSON string with scientific array support."""
    return json.loads(s, object_hook=scientific_array_hook)
