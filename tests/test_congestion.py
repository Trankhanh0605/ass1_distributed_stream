"""Member 3 congestion control behavior tests."""
import unittest

from common.congestion_control import CubicCongestionController
from common.constants import MAX_CWND, MIN_RTO


class CubicTests(unittest.TestCase):
    def test_slow_start_and_bounded_window(self):
        now = [0.0]
        ctrl = CubicCongestionController(clock=lambda: now[0])
        self.assertEqual(ctrl.window, 2)
        for _ in range(5):
            ctrl.on_ack(0.1)
        self.assertEqual(ctrl.window, 7)
        for _ in range(600):
            now[0] += 0.01
            ctrl.on_ack(0.1)
        self.assertLessEqual(ctrl.window, MAX_CWND)

    def test_loss_reduces_cwnd_and_timeout_backoff(self):
        now = [0.0]
        ctrl = CubicCongestionController(initial_cwnd=30, initial_ssthresh=20,
                                          clock=lambda: now[0])
        ctrl.on_loss()
        self.assertAlmostEqual(ctrl.cwnd, 24)
        self.assertEqual(ctrl.loss_events, 1)
        ctrl.on_loss()  # same loss episode
        self.assertEqual(ctrl.loss_events, 1)
        now[0] += 2.0
        before = ctrl.rto
        ctrl.on_timeout()
        self.assertEqual(ctrl.loss_events, 2)
        self.assertGreater(ctrl.rto, before)

    def test_rtt_estimator_and_pacing(self):
        ctrl = CubicCongestionController()
        ctrl.on_ack(0.08)
        self.assertAlmostEqual(ctrl.srtt, 0.08)
        self.assertGreaterEqual(ctrl.rto, MIN_RTO)
        self.assertGreater(ctrl.pacing_interval, 0)
        ctrl.on_ack(0.1)
        self.assertGreater(ctrl.srtt, 0.08)
        with self.assertRaises(ValueError):
            ctrl.on_ack(0)

    def test_invalid_parameters(self):
        with self.assertRaises(ValueError):
            CubicCongestionController(beta=2)
        with self.assertRaises(ValueError):
            CubicCongestionController(initial_cwnd=0)


if __name__ == '__main__':
    unittest.main()
