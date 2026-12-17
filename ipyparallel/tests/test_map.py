"""Tests for partitioning and gathering sequences."""

import pytest

from ipyparallel.client.map import RoundRobinMap


@pytest.mark.parametrize("nparts", [2, 7])
def test_round_robin_array_dtype(nparts):
    np = pytest.importorskip("numpy")
    # Uneven and empty partitions, with integers that float64 cannot represent.
    a = np.arange(10, dtype=np.uint64).reshape(5, 2) + 2**60
    mapper = RoundRobinMap()
    parts = [mapper.getPartition(a, i, nparts) for i in range(nparts)]
    result = mapper.joinPartitions(parts)
    assert result.dtype == a.dtype
    np.testing.assert_array_equal(result, a)


def test_round_robin_array_promotion():
    np = pytest.importorskip("numpy")
    parts = [np.array([1, 3], dtype=np.int16), np.array([2.5], dtype=np.float32)]
    result = RoundRobinMap().joinPartitions(parts)
    assert result.dtype == np.concatenate(parts).dtype
    np.testing.assert_array_equal(result, [1, 2.5, 3])
