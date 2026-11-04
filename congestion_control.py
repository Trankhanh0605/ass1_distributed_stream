"""Application-layer CUBIC-inspired congestion control and RTT-based rate pacing.

Units: congestion window is *packets/chunks*, all times are seconds.
This is an intentionally small educational implementation, not a wire-compatible
implementation of RFC 9438, and is not BBR.  Selective-repeat reliability and
receive-window flow control live in client.reliable_file_transfer.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Callable, Optional

from common.constants import (
    CUBIC_BETA, CUBIC_C, INITIAL_CWND, INITIAL_RTO, INITIAL_SSTHRESH,
    MAX_CWND, MAX_RTO, MIN_CWND, MIN_RTO,
)


@dataclass(frozen=True)
class CongestionSnapshot:
    cwnd: float
    ssthresh: float
    rto: float
    srtt: Optional[float]
    pacing_interval: float
    loss_events: int


class CubicCongestionController:
    """Slow start, cubic-style avoidance, multiplicative decrease and pacing.

    ``CUBIC_BETA=0.2`` is interpreted as *fraction lost on decrease*:
    ``cwnd <- (1 - 0.2) * cwnd``. RTT estimator uses Jacobson/Karels;
    retransmitted packets are excluded from RTT samples (Karn's algorithm).

    One instance per sender transfer. Call ``on_ack`` on new ACKs and
    ``on_loss`` on a loss episode. The owning sender handles outstanding
    packet accounting and waits until ``pacing_interval`` has elapsed.
    """

    def __init__(self, *, initial_cwnd: float = INITIAL_CWND,
                 initial_ssthresh: float = INITIAL_SSTHRESH,
                 max_cwnd: float = MAX_CWND,
                 cubic_c: float = CUBIC_C, beta: float = CUBIC_BETA,
                 initial_rto: float = INITIAL_RTO,
                 clock: Callable[[], float] = time.monotonic):
        if not (1 <= initial_cwnd <= max_cwnd and initial_ssthresh >= 1):
            raise ValueError("invalid congestion window configuration")
        if not (cubic_c > 0 and 0 < beta < 1):
            raise ValueError("invalid CUBIC parameters")
        self.clock = clock
        self.cwnd = float(initial_cwnd)
        self.ssthresh = float(initial_ssthresh)
        self.max_cwnd = float(max_cwnd)
        self.cubic_c = float(cubic_c)
        self.beta = float(beta)
        self.rto = max(MIN_RTO, min(MAX_RTO, float(initial_rto)))
        self.srtt: Optional[float] = None
        self.rttvar: Optional[float] = None
        self.w_max = self.cwnd
        self.epoch_start: Optional[float] = None
        self.loss_events = 0
        self.acked_packets = 0
        self._avoidance_acks = 0
        self._last_loss = float('-inf')

    @property
    def window(self) -> int:
        return max(MIN_CWND, min(int(math.floor(self.cwnd)), int(self.max_cwnd)))

    @property
    def pacing_interval(self) -> float:
        """Inter-packet delay using measured RTT/cwnd (not a BBR estimate)."""
        if self.srtt is None:
            return 0.001
        return max(0.0001, min(0.05, self.srtt / max(1.0, self.cwnd)))

    def on_ack(self, rtt_sample: Optional[float] = None) -> None:
        if rtt_sample is not None:
            if rtt_sample <= 0 or not math.isfinite(rtt_sample):
                raise ValueError("RTT sample must be positive and finite")
            self._update_rtt(rtt_sample)
        self.acked_packets += 1
        if self.cwnd < self.ssthresh:
            self.cwnd = min(self.max_cwnd, self.cwnd + 1)
            return
        now = self.clock()
        if self.epoch_start is None:
            self.epoch_start = now
        k = (self.w_max * self.beta / self.cubic_c) ** (1.0 / 3.0)
        target = self.cubic_c * ((now - self.epoch_start) - k) ** 3 + self.w_max
        # Packet-clocked adjustment, bounded to at most 1 packet per ACK.
        # This maintains progress when simulated time is nearly stationary.
        self._avoidance_acks += 1
        additive = 1.0 / max(self.cwnd, 1.0)
        cubic_step = max(0.0, target - self.cwnd) / max(self.cwnd, 1.0)
        self.cwnd = min(self.max_cwnd, self.cwnd + min(1.0, max(additive, cubic_step)))

    def on_loss(self) -> None:
        """Notify one loss *episode*; collapse repeated timeouts per RTO."""
        now = self.clock()
        if now - self._last_loss < max(self.rto, 0.01):
            return
        self._last_loss = now
        self.loss_events += 1
        self.w_max = self.cwnd
        self.cwnd = max(float(MIN_CWND), self.cwnd * (1.0 - self.beta))
        self.ssthresh = max(float(MIN_CWND), self.cwnd)
        self.epoch_start = None

    def on_timeout(self) -> None:
        self.on_loss()
        self.rto = min(MAX_RTO, max(MIN_RTO, self.rto * 2.0))

    def _update_rtt(self, sample: float) -> None:
        if self.srtt is None:
            self.srtt = sample
            self.rttvar = sample / 2.0
        else:
            assert self.rttvar is not None
            self.rttvar = (1.0 - 0.25) * self.rttvar + 0.25 * abs(self.srtt - sample)
            self.srtt = (1.0 - 0.125) * self.srtt + 0.125 * sample
        self.rto = max(MIN_RTO, min(MAX_RTO, self.srtt + max(0.01, 4.0 * self.rttvar)))

    def snapshot(self) -> CongestionSnapshot:
        return CongestionSnapshot(self.cwnd, self.ssthresh, self.rto,
                                  self.srtt, self.pacing_interval,
                                  self.loss_events)


# Friendly aliases for group integration.
CongestionController = CubicCongestionController
