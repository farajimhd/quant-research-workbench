"""V7 relative targets with V6's frozen physical-bar representation."""
import torch

from ..phase2_v5.model import HORIZONS
from ..phase2_v5.run_train import predict
from ..phase2_v6.close_trials import CloseTrialEvaluation, CloseTrialGradients, QuoteSession
from ..phase2_v6.relative_targets import ACTIVITY, PRICE
from .data import latest_references, select_policy
from .model import coordinate_errors, decode_targets, raw_reference


class TargetSession(QuoteSession):
    def __init__(self, *args, price, activity, **options):
        super().__init__(*args, midpoint=True, **options)
        refs, masks = [], []
        offset = 0
        for frame, (raw, logs, valid, _) in enumerate(self.targets):
            ends = self.rows[:, frame] - offset
            endpoints, inverse = ends.unique(return_inverse=True)
            local, available = latest_references(logs, valid, endpoints)
            refs.append(local[inverse])
            masks.append(available[inverse])
            offset += len(raw)
        self.target_refs = select_policy(torch.stack(refs, 1), price, activity)
        self.target_ref_valid = select_policy(torch.stack(masks, 1), price, activity)
        self.extra_stream_tensors += (self.target_refs, self.target_ref_valid)

    def forecast_anchors(self, indices):
        return (*super().forecast_anchors(indices), self.target_refs[indices], self.target_ref_valid[indices])


class TargetReadout:
    def __init__(self, teacher):
        device = teacher.mean.device
        self.center = teacher.mean[:18].clone()
        self.center[list((*PRICE, *ACTIVITY))] = 0.
        self.scale = teacher.scale[:18].clone()
        self.scale[list(PRICE)] = .01
        self.frame = torch.repeat_interleave(torch.arange(len(HORIZONS)), torch.tensor(HORIZONS)).to(device)
        self.active = torch.zeros(18, dtype=torch.bool, device=device)
        self.active[list((*PRICE, *ACTIVITY))] = True

    def decode(self, code, anchors, observed):
        ref = raw_reference(anchors).index_select(1, self.frame)
        out = decode_targets(code, ref, self.scale, self.center)
        # The diagnostic records which valid target coordinates used fallback
        # references. Quantity-group coordinates can depend on several refs.
        price, volume, trades, bid, bids, ask, asks = observed.unbind(-1)
        quantities = volume & bid & ask
        out["reference_observed"] = torch.stack(
            (price, price, price, price, quantities, quantities & trades,
             price, price, price, price, quantities, bids,
             price, price, price, price, quantities, asks), -1).index_select(1, self.frame)
        out["near_zero"] = torch.zeros_like(out["reference_observed"])
        out["frame_losses"] = None
        return out

    def add_coordinate_error(self, prediction, logs, valid):
        return coordinate_errors(prediction, logs, valid, self.scale)


class TargetOutput:
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        self.relative = TargetReadout(teacher)

    def forecast(self, inputs, anchors):
        encoded = predict(self.model, self.teacher, inputs, self.args, coordinate_only=True)
        return self.relative.decode(encoded["normalized"], *anchors[3:5])


class TargetGradients(TargetOutput, CloseTrialGradients):
    pass


class TargetEvaluation(TargetOutput, CloseTrialEvaluation):
    pass
