from collections import defaultdict, deque
from datetime import datetime, timedelta

class FeatureEngineer:
    def __init__(self):
        """
        Maintains state for sliding window features.
        In a real distributed system, this would use Redis/Flink state.
        For local simulation, we use in-memory dictionaries.
        """
        # User history: list of (timestamp, amount)
        self.user_history = defaultdict(deque)
        
    def process_event(self, event):
        """
        Engineers features for a single event.
        IMPORTANT: Updates state AFTER extracting features to prevent leakage.
        
        Args:
            event (dict): Raw event dictionary.
            
        Returns:
            dict: Dictionary of features ready for the model.
        """
        user_id = event['user_id']
        amount = event['amount']
        timestamp_str = event['timestamp']
        
        # Parse timestamp (ISO 8601)
        # Using a simple parser for strict performance, or built-in
        # For this example, assuming ISO format from event generator
        try:
            current_ts = datetime.fromisoformat(timestamp_str)
        except ValueError:
            current_ts = datetime.now() # Fallback

        # --- Extract Features (BEFORE updating state) ---
        
        # 1. Stateless features
        hour_of_day = current_ts.hour
        
        # 2. Stateful features (Window Aggregations)
        # We need to prune history first based on the current event time (simulating time passing)
        self._prune_history(user_id, current_ts, window_minutes=60)
        
        history = self.user_history[user_id]
        
        # count_1h
        count_1h = len(history)
        
        # sum_1h
        sum_1h = sum(x[1] for x in history)
        
        # avg_1h
        avg_1h = sum_1h / count_1h if count_1h > 0 else 0.0
        
        # previous_amount (velocity)
        prev_amount = history[-1][1] if history else 0.0
        
        features = {
            'amount': amount,
            'hour_of_day': hour_of_day,
            'count_1h': count_1h,
            'sum_1h': sum_1h,
            'avg_1h': avg_1h,
            'ratio_to_avg': amount / avg_1h if avg_1h > 0 else 1.0,
            'diff_from_prev': amount - prev_amount
        }
        
        # --- Update State (AFTER extraction) ---
        self.user_history[user_id].append((current_ts, amount))
        
        return features

    def _prune_history(self, user_id, current_ts, window_minutes=60):
        """Removes events older than window_minutes from user history."""
        cutoff_time = current_ts - timedelta(minutes=window_minutes)
        dq = self.user_history[user_id]
        
        while dq and dq[0][0] < cutoff_time:
            dq.popleft()
