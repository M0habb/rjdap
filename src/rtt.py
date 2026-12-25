INITIAL_RTO = 0.2
MIN_RTO = 0.1
MAX_RTO = 1.0
MARGIN = 0.05


class RttEstimator:
    def __init__(self):
        self.srtt = None
        self.rttvar = 0.0
        self.rto = INITIAL_RTO

    def sample(self, seconds):
        if self.srtt is None:
            self.srtt = seconds
            self.rttvar = seconds / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - seconds)
            self.srtt = 0.875 * self.srtt + 0.125 * seconds
        timeout = self.srtt + max(MARGIN, 4 * self.rttvar)
        self.rto = min(max(timeout, MIN_RTO), MAX_RTO)

    def backoff(self):
        self.rto = min(self.rto * 2, MAX_RTO)