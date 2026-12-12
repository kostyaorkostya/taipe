from collections.abc import Iterator
from pathlib import Path

import pytest
from support import MetricsPeer


@pytest.fixture
def metrics_peer(tmp_path: Path) -> Iterator[MetricsPeer]:
    peer = MetricsPeer(tmp_path / "metrics.sock")
    yield peer
    peer.close()
