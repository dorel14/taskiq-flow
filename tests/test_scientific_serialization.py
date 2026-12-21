"""Tests for scientific array serialization support."""

import base64
import json
import pickle
from collections.abc import Iterator

import pytest

from taskiq_flow.serialization import (
    PickleDisabledError,
    dumps_scientific,
    is_pickle_allowed,
    loads_scientific,
    set_allow_pickle,
)

# Optional imports
try:
    import numpy as np

    HAS_NUMPY = True
except ImportError:
    HAS_NUMPY = False

try:
    import xarray as xr

    HAS_XARRAY = True
except ImportError:
    HAS_XARRAY = False

try:
    import zarr

    HAS_ZARR = True
except ImportError:
    HAS_ZARR = False


@pytest.mark.skipif(not HAS_NUMPY, reason="numpy not installed")
class TestNumPySerialization:
    """Tests for NumPy array serialization."""

    def test_simple_array_roundtrip(self) -> None:
        """Test that a simple 1D array survives serialization."""
        arr = np.array([1, 2, 3, 4, 5])
        serialized = dumps_scientific(arr)
        deserialized = loads_scientific(serialized)
        assert np.array_equal(arr, deserialized)

    def test_2d_array_roundtrip(self) -> None:
        """Test that a 2D array survives serialization."""
        arr = np.array([[1, 2], [3, 4]])
        serialized = dumps_scientific(arr)
        deserialized = loads_scientific(serialized)
        assert np.array_equal(arr, deserialized)

    def test_array_with_dtype(self) -> None:
        """Test that dtype is preserved during serialization."""
        arr = np.array([1.1, 2.2, 3.3], dtype=np.float64)
        serialized = dumps_scientific(arr)
        deserialized = loads_scientific(serialized)
        assert arr.dtype == deserialized.dtype
        assert np.array_equal(arr, deserialized)


@pytest.mark.skipif(not HAS_XARRAY, reason="xarray not installed")
class TestXArraySerialization:
    """Tests for XArray serialization."""

    def test_dataset_roundtrip(self) -> None:
        """Test that a Dataset survives serialization."""
        ds = xr.Dataset({"var": (["x", "y"], [[1, 2], [3, 4]])})
        serialized = dumps_scientific(ds)
        deserialized = loads_scientific(serialized)
        # Compare variables
        assert "var" in deserialized
        assert np.array_equal(ds["var"].values, deserialized["var"].values)

    def test_dataarray_roundtrip(self) -> None:
        """Test that a DataArray survives serialization."""
        da = xr.DataArray([1, 2, 3], dims=["x"])
        serialized = dumps_scientific(da)
        deserialized = loads_scientific(serialized)
        assert np.array_equal(da.values, deserialized.values)


@pytest.fixture
def allow_pickle() -> Iterator[None]:
    """Temporarily enable pickle (Zarr needs it), restoring the previous mode."""
    previous = is_pickle_allowed()
    set_allow_pickle(True)
    yield
    set_allow_pickle(previous)


@pytest.mark.skipif(not HAS_ZARR, reason="zarr not installed")
@pytest.mark.usefixtures("allow_pickle")
class TestZarrSerialization:
    """Tests for Zarr storage serialization (pickle explicitly enabled)."""

    def test_array_roundtrip(self) -> None:
        """Test that a Zarr array survives serialization."""
        z = zarr.zeros((10,), chunks=(5,))
        z[:5] = [1, 2, 3, 4, 5]
        serialized = dumps_scientific(z)
        deserialized = loads_scientific(serialized)
        # Zarr arrays may not have a simple equality; check stored data
        assert np.array_equal(z[:], deserialized[:])


# --- P1 security: pickle is opt-in -------------------------------------------

_EXECUTED: list[str] = []


def _mark_executed(tag: str) -> None:
    _EXECUTED.append(tag)


class _Exploit:
    """Object whose unpickling runs code (stand-in for an attacker payload)."""

    def __reduce__(self) -> tuple[object, tuple[str]]:
        return (_mark_executed, ("pwned",))


def _malicious_payload(kind: str) -> str:
    data = base64.b64encode(pickle.dumps(_Exploit())).decode("ascii")
    return json.dumps({"__scientific_array__": True, "type": kind, "data": data})


class TestPickleIsOptIn:
    """Unpickling backend data must be refused unless explicitly enabled."""

    def setup_method(self) -> None:
        """Reset the execution marker; pickle must start disabled."""
        _EXECUTED.clear()
        assert not is_pickle_allowed(), "pickle must be disabled by default"

    @pytest.mark.skipif(not HAS_ZARR, reason="zarr not installed")
    def test_zarr_payload_refused_without_executing(self) -> None:
        """A crafted Zarr payload is rejected and its code never runs."""
        with pytest.raises(PickleDisabledError):
            loads_scientific(_malicious_payload("zarr"))
        assert _EXECUTED == []

    @pytest.mark.skipif(not HAS_XARRAY, reason="xarray not installed")
    def test_legacy_xarray_pickle_payload_refused(self) -> None:
        """Legacy ``xarray_pickle`` payloads are rejected too."""
        with pytest.raises(PickleDisabledError):
            loads_scientific(_malicious_payload("xarray_pickle"))
        assert _EXECUTED == []

    @pytest.mark.skipif(not HAS_ZARR, reason="zarr not installed")
    def test_zarr_encoding_refused_with_guidance(self) -> None:
        """Encoding Zarr fails early with a message explaining the opt-in."""
        with pytest.raises(PickleDisabledError, match="TASKIQ_FLOW_ALLOW_PICKLE"):
            dumps_scientific(zarr.zeros((2,)))

    @pytest.mark.skipif(not HAS_NUMPY, reason="numpy not installed")
    def test_numpy_does_not_need_pickle(self) -> None:
        """NumPy arrays keep working with pickle disabled (no pickle involved)."""
        arr = np.arange(4)
        assert np.array_equal(loads_scientific(dumps_scientific(arr)), arr)
