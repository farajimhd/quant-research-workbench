from types import SimpleNamespace

from ..phase2_v5.run_train import ForecastEvaluation
from .batch_profile import CLOSE, DOWN, UP, select


def test_profile_selects_throughput_only_within_validation_guardrails():
    def row(batch,workers,rate,loss=.2,close=.1,down=64.,up=62.):
        return dict(batch_size=batch,workers=workers,lanes=3,
                    train={"origins_per_second":rate},
                    evaluation={"loss":loss,CLOSE:close,DOWN:down,UP:up})

    baseline = (8192,8,3)
    rows = [row(*baseline[:2],400000),row(8192,12,450000),row(4096,8,490000,down=62.),
            row(16384,8,500000,close=.12),row(*baseline[:2],410000)]
    assert select(rows,baseline)["workers"] == 12


def test_validation_graph_buckets_use_validation_batch_size():
    evaluation = ForecastEvaluation.__new__(ForecastEvaluation)
    evaluation.args = SimpleNamespace(batch_size=4096,validation_batch_size=8192)
    assert evaluation.bucket(8192) == 8192
    evaluation.args.batch_size = 16384
    assert evaluation.bucket(8050) == 8192
