"""Joint gradients and native-unit evaluation on the certified origin split."""
import torch

from ..phase2_v5.metrics import Metrics
from ..phase2_v6.close_trials import FIELDS, SCOPES, close_totals
from .model import objective


class JointGradients:
    component_names = ()

    def __init__(self, model, teacher, args):
        self.model, self.args = model, args

    def window_buffer(self, count):
        return None

    def __call__(self, inputs, logs, valid, *anchors):
        prediction = self.model(inputs)
        loss = objective(self.model, prediction, logs, valid, anchors, self.args.loss_weights,
                         self.args.consistency_weight)
        loss.backward()
        return loss.detach()


class JointEvaluation(JointGradients):
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        device = teacher.mean.device
        self.metrics = Metrics(device, fine_moves=2)
        self.close = torch.zeros((len(SCOPES), len(FIELDS)), device=device, dtype=torch.float64)
        self.activity_negative = torch.zeros((), device=device, dtype=torch.int64)

    def reset(self):
        self.metrics.reset()
        self.close.zero_()
        self.activity_negative.zero_()

    def __call__(self, inputs, logs, valid, evidence, anchors):
        forecast = self.model(inputs)
        self.metrics.add(forecast, valid, evidence)
        raw, last, last_valid = evidence
        self.close.add_(close_totals(forecast["logs"][:, 0, 3].double().exp(), raw[:, 0, 3],
                                    last[:, 0, 0], valid[:, 0, 3] & last_valid[:, 0, 0], anchors[2]))
        cols = [4, 5, 10, 11, 16, 17]
        self.activity_negative.add_((valid[..., cols] & (forecast["logs"][..., cols] < 0)).sum())
        loss = objective(self.model, forecast, logs, valid, anchors, self.args.loss_weights,
                         self.args.consistency_weight)
        return loss, loss

    def result(self, count):
        result = self.metrics.result()
        result["negative_activity"] = int(self.activity_negative)
        for scope, values in zip(SCOPES, self.close.tolist()):
            n, quotes, model, mid, last, down, up, md, mu, bd, bu, flat = values
            row = (int(n), int(quotes), model/max(n, 1), mid/max(n, 1), last/max(n, 1), int(down), int(up),
                   100*md/max(down, 1), 100*mu/max(up, 1), 100*bd/max(down, 1), 100*bu/max(up, 1),
                   100*flat/max(n, 1))
            result.update({f"close_trial/{scope}/{key}": value for key, value in zip(FIELDS, row)})
        return result
