from river import drift
import logging

logger = logging.getLogger(__name__)

class DriftDetector:
    def __init__(self, drift_threshold=0.002):
        """
        Initialize Drift Detector using ADWIN (Adaptive Windowing).
        ADWIN is parameter-free (except for delta) and works well for streaming data.
        """
        self.adwin = drift.ADWIN(delta=drift_threshold)
        self.drift_detected = False
        self.n_drift = 0

    def update(self, error):
        """
        Update the drift detector with the latest prediction error (0 for correct, 1 for incorrect).
        For regression/probability, error can be the absolute error.
        
        Returns:
            bool: True if drift is detected, False otherwise.
        """
        self.adwin.update(error)
        
        if self.adwin.drift_detected:
            self.drift_detected = True
            self.n_drift += 1
            logger.warning(f"Concept Drift Detected! Total drifts: {self.n_drift}")
            return True
        
        self.drift_detected = False
        return False

    def reset(self):
        """Resets the drift detector state."""
        self.adwin = drift.ADWIN()
        self.drift_detected = False
