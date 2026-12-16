"""GPU sharing through NVIDIA Multi-Process Service (MPS): the manager side.

A manager with ``manager.gpu_sharing=mps`` shares the GPUs of its own node when
``nvidia-cuda-mps-control`` is on its ``PATH`` and the node's CUDA device ids
resolve to distinct full UUIDs (clients are masked by UUID); otherwise it warns
once and shares nothing.
"""

import logging
import shutil
from collections.abc import Sequence

from ._allocation import Node
from ._manager_binding import on_host

_LOGGER = logging.getLogger(__name__)
#: The MPS control program, found on the manager's ``PATH``.
MPS_CONTROL = "nvidia-cuda-mps-control"


def _resolve_gpu_uuids(gpu_ids: Sequence[str]) -> dict[str, str] | None:
    """Return the full UUID (``GPU-...``) of each of this host's CUDA device ids, or ``None`` when they cannot be
    resolved."""

    # ponytail: no probe yet, so no node shares; the CUDA probe replaces this stub.
    return None


def local_sharing(nodes: Sequence[Node], hostname: str) -> tuple[str, dict[str, str]] | None:
    """Return the host of the manager's own node and the UUID of each of its GPU ids, when it can share its GPUs.

    The node shares when its CUDA device ids are known, :data:`MPS_CONTROL` is on ``PATH`` and the ids resolve to
    as many distinct UUIDs. Otherwise a node with GPUs gets one warning naming why.

    :param nodes: The allocation's nodes.
    :param hostname: The manager's host name.
    :return: ``(host, {gpu_id: uuid})``, or ``None`` when the node does not share.
    """

    node = next((node for node in nodes if on_host(node, hostname)), None)
    if node is None or not node.gpus:
        return None
    ids = node.gpu_ids
    if not ids or node.gpu_variable != "CUDA_VISIBLE_DEVICES":
        reason = "its CUDA device ids (CUDA_VISIBLE_DEVICES) are not known"
    elif shutil.which(MPS_CONTROL) is None:
        reason = f"{MPS_CONTROL} is not on PATH"
    else:
        uuids = _resolve_gpu_uuids(ids)
        if uuids is not None and set(uuids) == set(ids) and len(set(uuids.values())) == len(ids):
            return node.host, dict(uuids)
        reason = "its GPU ids do not resolve to distinct UUIDs"
    _LOGGER.warning(
        "manager.gpu_sharing=mps, but this node does not share its GPUs: %s", reason, extra={"context": "gpu_sharing"}
    )
    return None
