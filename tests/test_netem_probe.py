import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import netem_probe


class NetemProbeTests(unittest.TestCase):
    def test_probe_on_an_unimpaired_loopback_loses_nothing_and_is_fast(self):
        up, down, trips, lost = netem_probe.run_probe(0, 5, 1.0)
        self.assertEqual(lost, 0)
        self.assertEqual((len(up), len(down), len(trips)), (5, 5, 5))
        for value in up + down:
            self.assertLess(value, 50)

    def test_delay_only_on_the_hub_side_is_accepted(self):
        self.assertTrue(netem_probe.judge([0.1] * 5, [150.2] * 5, 150))

    def test_delay_in_both_directions_is_rejected(self):
        self.assertFalse(netem_probe.judge([150.0] * 5, [150.0] * 5, 150))

    def test_no_delay_at_all_is_rejected(self):
        self.assertFalse(netem_probe.judge([0.1] * 5, [0.1] * 5, 150))

    def test_a_probe_with_no_answers_is_rejected(self):
        self.assertFalse(netem_probe.judge([], [150.0], 150))
        self.assertFalse(netem_probe.judge([0.1], [], 150))


if __name__ == "__main__":
    unittest.main()
