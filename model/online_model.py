from river import linear_model
from river import preprocessing
from river import compose
from river import metrics
from river import optim
import logging

logger = logging.getLogger(__name__)

class OnlineFraudModel:
    def __init__(self):
        """
        Initializes the online learning model.
        Using a Pipeline of Standard Scaler -> Logistic Regression.
        """
        self.model = compose.Pipeline(
            preprocessing.StandardScaler(),
            linear_model.LogisticRegression(optimizer=optim.SGD(lr=0.01))
        )
        self.metric = metrics.ROCAUC()
        self.n_trained = 0

    def predict_one(self, features):
        """
        Predict probability of fraud (class 1) for a single instance.
        """
        # score_one gives P(y=1|x) for binary classification
        try:
            prob_fraud = self.model.predict_proba_one(features).get(1, 0.0)
            return prob_fraud
        except Exception as e:
            # Fallback for initialization phase or empty model
            return 0.0

    def learn_one(self, features, label):
        """
        Update the model with a single labeled instance.
        """
        self.model.learn_one(features, label)
        self.n_trained += 1
        
        # Update internal metric tracking
        self.metric.update(label, self.predict_one(features))
        
    def get_current_metric(self):
        return self.metric.get()

    def reset_model(self):
        """
        Resets the model state. Useful when catastrophic drift is detected.
        """
        logger.info("Resetting online model due to drift.")
        self.model = compose.Pipeline(
            preprocessing.StandardScaler(),
            linear_model.LogisticRegression(optimizer=linear_model.optim.SGD(lr=0.01))
        )
        self.metric = metrics.ROCAUC()
        self.n_trained = 0
