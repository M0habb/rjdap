# Adaptive retransmission timeout, in seconds. One estimator is kept for each peer.

INITIAL_RTO = 0.2
MIN_RTO = 0.1
MAX_RTO = 1.0
MARGIN = 0.05


class RttEstimator:
    def __init__(self):
        self.srtt = None    # smoothed round-trip time, None until the first sample
        self.rttvar = 0.0   # how much the round-trip time varies
        self.rto = INITIAL_RTO

    def sample(self, seconds):
        # Only call this for an exchange that was never retransmitted (Karn's rule).
        if self.srtt is None:
            self.srtt = seconds
            self.rttvar = seconds / 2
        else:
            # RTTVAR must be updated first, because it uses the old SRTT.
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - seconds)
            self.srtt = 0.875 * self.srtt + 0.125 * seconds
        timeout = self.srtt + max(MARGIN, 4 * self.rttvar)
        self.rto = min(max(timeout, MIN_RTO), MAX_RTO)

    def backoff(self):
        # The longer timeout stays until the next clean sample replaces it.
        self.rto = min(self.rto * 2, MAX_RTO)
