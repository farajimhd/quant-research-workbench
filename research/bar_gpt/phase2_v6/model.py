"""Learn temporal summaries over ordered windows of frozen physical bar embeddings."""
import torch
from torch import nn
from ..phase2_v5.model import Forecast, Residual, SLOTS
from ..phase2_v5.run_train import ForecastEvaluation, ForecastGradients
from . import consistency


class Head(nn.Module):
    def __init__(self, parent):
        super().__init__()
        self.context, self.heads = parent.context, parent.heads

    def encode(self, summaries):
        return self.context(summaries.flatten(1))

    def forward(self, summaries):
        return self.heads(self.encode(summaries)).view(-1, SLOTS, 32)


class BarForecast(nn.Module):
    def __init__(self, parent: Forecast):
        super().__init__()
        residual = Residual(64)
        nn.init.zeros_(residual.branch[-1].weight)
        nn.init.zeros_(residual.branch[-1].bias)
        self.temporal = nn.Sequential(parent.compress, nn.GELU(), residual)
        self.head = Head(parent)
        self.register_buffer("offsets", torch.arange(-63, 1), persistent=False)

    def summaries(self, inputs):
        bank, ends = inputs
        # Gradients from repeated endpoints accumulate on the current update.
        # Reusing these summaries after AdamW steps would give stale activations.
        unique, reverse = torch.unique(ends.flatten(), return_inverse=True)
        windows = bank[unique[:, None] + self.offsets]
        return self.temporal(windows.flatten(1))[reverse].view(*ends.shape, 64)

    def encode(self, inputs):
        return self.head.encode(self.summaries(inputs))

    def forward(self, inputs):
        return self.head(self.summaries(inputs))


class CachedGradients(ForecastGradients):
    """Reuse the fixed-shape objective graph while differentiating ragged temporal inputs."""
    def __init__(self, model, teacher, args):
        super().__init__(model.head, teacher, args)
        self.forecaster = model
        self.graph_input_grads = {}

    def window_buffer(self, n):
        return None

    def backward(self, inputs, logs, valid, *anchors):
        leaf = inputs.detach().requires_grad_()
        loss = super().backward(leaf, logs, valid, *anchors)
        self.input_grad = leaf.grad
        return loss

    def __call__(self, inputs, logs, valid, *anchors):
        summaries = self.forecaster.summaries(inputs)
        n = len(summaries)
        bucket = self.bucket(n)
        loss = super().__call__(summaries.detach(), logs, valid, *anchors)
        if bucket in self.graphs:
            # During capture, autograd fixes the leaf gradient's storage. Replay
            # rewrites it for the current batch, including after switching buckets.
            grad = self.graph_input_grads.setdefault(bucket, self.input_grad)[:n]
        else:
            grad = self.input_grad
        summaries.backward(grad)
        return loss


class CachedEvaluation(ForecastEvaluation):
    def __init__(self, model, teacher, args):
        super().__init__(model.head, teacher, args)
        self.forecaster = model

    def window_buffer(self, n):
        return None

    def __call__(self, inputs, logs, valid, evidence, anchors):
        return super().__call__(self.forecaster.summaries(inputs), logs, valid, evidence, anchors)


class ConsistencyGradients(CachedGradients):
    component_names = CachedGradients.component_names + ("cross_timeframe",)

    def objective(self, forecast, logs, valid, anchors):
        *base_anchors, matched = anchors
        total = super().objective(forecast, logs, valid, base_anchors)
        extra = self.args.consistency_weight * consistency.loss(
            consistency.sums(forecast["logs"], logs, valid, matched))
        if self.components is not None:
            self.components = torch.cat((self.components, extra.detach().reshape(1)))
        return total + extra


class ConsistencyEvaluation(CachedEvaluation):
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        self.totals = torch.zeros((len(consistency.PAIRS), 5), device="cuda", dtype=torch.float64)

    def reset(self):
        super().reset()
        self.totals.zero_()

    def result(self, count):
        return {**super().result(count), **consistency.metrics(self.totals.cpu(), count)}

    def objective(self, out, logs, valid, anchors):
        *base_anchors, matched = anchors
        total, original = super().objective(out, logs, valid, base_anchors)
        totals = consistency.sums(out["logs"], logs, valid, matched, diagnostics=True)
        self.totals.add_(totals)
        return total + self.args.consistency_weight * consistency.loss(totals), original
