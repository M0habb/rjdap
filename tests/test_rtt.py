import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import protocol as p
import server
from rtt import RttEstimator
from tests.test_fragments import computed_worker, nack
from tests.test_join_dispatch import HUB, address, make_worker
from tests.test_lease import ack, beat, make_hub, result


def ack_result(node, now):
    message = p.Message(p.ACK_RESULT, 1, 1, 1, p.pack_ack_result(p.ACK_ACCEPTED))
    node.handle(p.encode(message), HUB, now)


class EstimatorTests(unittest.TestCase):
    def test_the_timeout_starts_at_200_ms(self):
        self.assertEqual(RttEstimator().rto, 0.2)

    def test_the_first_sample_of_150_ms_gives_450_ms(self):
        rtt = RttEstimator()
        rtt.sample(0.15)
        self.assertAlmostEqual(rtt.srtt, 0.15)
        self.assertAlmostEqual(rtt.rttvar, 0.075)
        self.assertAlmostEqual(rtt.rto, 0.45)

    def test_a_second_sample_of_150_ms_gives_375_ms(self):
        rtt = RttEstimator()
        rtt.sample(0.15)
        rtt.sample(0.15)
        self.assertAlmostEqual(rtt.rttvar, 0.05625)
        self.assertAlmostEqual(rtt.rto, 0.375)

    def test_the_variance_uses_the_old_srtt(self):
        rtt = RttEstimator()
        rtt.sample(0.1)
        rtt.sample(0.2)
        # RTTVAR = 0.75 * 0.05 + 0.25 * |0.1 - 0.2|, SRTT = 0.875 * 0.1 + 0.125 * 0.2
        self.assertAlmostEqual(rtt.rttvar, 0.0625)
        self.assertAlmostEqual(rtt.srtt, 0.1125)
        self.assertAlmostEqual(rtt.rto, 0.3625)

    def test_the_margin_is_at_least_50_ms(self):
        rtt = RttEstimator()
        for number in range(30):
            rtt.sample(0.15)
        self.assertAlmostEqual(rtt.rto, 0.2)

    def test_the_timeout_stays_between_100_and_1000_ms(self):
        fast = RttEstimator()
        fast.sample(0.001)
        slow = RttEstimator()
        slow.sample(2.0)
        self.assertEqual((fast.rto, slow.rto), (0.1, 1.0))

    def test_backoff_doubles_up_to_1000_ms(self):
        rtt = RttEstimator()
        values = []
        for number in range(4):
            rtt.backoff()
            values.append(rtt.rto)
        self.assertEqual(values, [0.4, 0.8, 1.0, 1.0])

    def test_a_clean_sample_ends_the_backoff(self):
        rtt = RttEstimator()
        rtt.backoff()
        rtt.backoff()
        rtt.sample(0.15)
        self.assertAlmostEqual(rtt.rto, 0.45)


class HubRttTests(unittest.TestCase):
    def timer(self, hub):
        return hub.workers[address(1)].rtt

    def test_an_ack_is_measured(self):
        hub, sock = make_hub()
        ack(hub, 1, 0.15)
        self.assertAlmostEqual(self.timer(hub).rto, 0.45)

    def test_the_ack_of_a_retransmitted_dispatch_is_not_measured(self):
        hub, sock = make_hub()
        hub.check_timers(0.2)
        ack(hub, 1, 0.3)
        self.assertIsNone(self.timer(hub).srtt)
        self.assertEqual(self.timer(hub).rto, 0.4)

    def test_an_ack_after_an_implicit_confirmation_is_not_measured(self):
        hub, sock = make_hub()
        beat(hub, 1, 0.1, 1, 1, 5)
        ack(hub, 1, 0.15)
        self.assertIsNone(self.timer(hub).srtt)

    def test_a_repeated_ack_is_not_measured(self):
        hub, sock = make_hub()
        ack(hub, 1, 0.15)
        ack(hub, 1, 0.9)
        self.assertAlmostEqual(self.timer(hub).srtt, 0.15)

    def test_the_backed_off_timeout_is_kept_for_the_next_task(self):
        hub, sock = make_hub()
        hub.check_timers(0.2)
        ack(hub, 1, 0.3)
        result(hub, 1, 0.5)
        hub.assign(1.0)
        self.assertAlmostEqual(hub.workers[address(1)].deadline, 1.4)

    def test_a_measured_timeout_is_used_for_the_next_task(self):
        hub, sock = make_hub()
        ack(hub, 1, 0.15)
        result(hub, 1, 0.5)
        hub.assign(1.0)
        self.assertAlmostEqual(hub.workers[address(1)].deadline, 1.45)


class WorkerRttTests(unittest.TestCase):
    def join_ack(self, node, now):
        node.handle(p.encode(p.Message(p.JOIN_ACK, worker_id=1)), HUB, now)

    def test_a_join_ack_is_measured(self):
        node, sock = make_worker(joined=False)
        node.tick(5.0)
        self.join_ack(node, 5.15)
        self.assertAlmostEqual(node.rtt.rto, 0.45)

    def test_a_retransmitted_join_is_not_measured(self):
        node, sock = make_worker(joined=False)
        node.tick(5.0)
        node.tick(5.2)
        self.join_ack(node, 5.3)
        self.assertIsNone(node.rtt.srtt)
        self.assertEqual(node.rtt.rto, 0.4)

    def test_a_result_ack_is_measured(self):
        node, sock, fragments = computed_worker(k=1)
        ack_result(node, node.result_deadline - 0.05)
        self.assertAlmostEqual(node.rtt.rto, 0.45)

    def test_the_ack_of_a_retransmitted_result_is_not_measured(self):
        node, sock, fragments = computed_worker(k=1)
        node.tick(node.result_deadline)
        ack_result(node, node.result_deadline)
        self.assertIsNone(node.rtt.srtt)
        self.assertEqual(node.rtt.rto, 0.4)

    def test_an_ack_after_a_selective_resend_is_not_measured(self):
        node, sock, fragments = computed_worker()
        now = node.result_deadline - 0.05
        node.handle(nack([1]), HUB, now)
        ack_result(node, now)
        self.assertIsNone(node.rtt.srtt)


if __name__ == "__main__":
    unittest.main()
