"""Single-bar preparation, fixed-shape CUDA replay, and reconstruction metrics."""
from types import SimpleNamespace
import math

import numpy as np
import torch

from ..phase0_v7.metrics import Metrics
from ..phase2_v5.data import bar_features, log_grid
from .model import loss, reconstruct


def learning_rate(epoch):
    if not 0 <= epoch < 10:
        raise ValueError("Expected a zero-based epoch in a ten-pass schedule")
    if epoch == 9:
        return 1e-6
    return 1e-6 + .5*(1e-5-1e-6)*(1+math.cos(math.pi*epoch/9))


def prepare(teacher, records):
    """Reuse V6 feature assembly and restore the sealed causal gap per bar."""
    device = teacher.mean.device
    blocks = []
    for frame in sorted({frame for frame,_ in records}):
        rows = np.concatenate([x for f,x in records if f == frame])
        n = len(rows)
        padded = (n+63)//64*64
        raw = np.zeros((padded,18), dtype=np.float32)
        valid = np.zeros((padded,18), dtype=bool)
        clocks = np.zeros(padded,dtype=np.int64)
        raw[:n], valid[:n], clocks[:n] = rows["values"],rows["valid"],rows["end_us"]
        raw, valid, clocks = (torch.from_numpy(x).to(device,non_blocking=True)
                              for x in (raw,valid,clocks))
        logs = log_grid(raw,valid)
        frame_ids = torch.full((padded//64,),frame,dtype=torch.int64,device=device)
        features = bar_features(teacher, logs, valid, clocks, frame_ids)[:n]
        previous = torch.from_numpy(rows["previous_us"].copy()).to(device,non_blocking=True)
        gap = clocks[:n] - previous
        normalized = (torch.log1p(gap.double()/frame).float()-teacher.mean[22])/teacher.scale[22]
        features[:,18] = 0.
        features[:,22,0] = torch.where(features[:,22,1].bool(),normalized,0.)
        features[:,22] = torch.where((gap>0)[:,None],features[:,22],0.)
        blocks.append((features,logs[:n],features[:,:18,2].bool(),raw[:n],valid[:n],
                       torch.full((n,),frame,dtype=torch.int64,device=device)))
    return tuple(torch.cat(values) for values in zip(*blocks))


class Update:
    def __init__(self, teacher, optimizer, batch, *, bf16, graph):
        self.teacher, self.optimizer = teacher,optimizer
        self.params = [p for p in teacher.parameters() if p.requires_grad]
        self.bf16, self.graph_enabled, self.batch = bf16,graph,batch
        self.graph = None

    def backward(self, features, logs, valid):
        out = reconstruct(self.teacher,features,bf16=self.bf16)
        result, parts = loss(self.teacher,out,logs,valid)
        result.backward()
        norm = torch.nn.utils.clip_grad_norm_(self.params,1.)
        return torch.stack((result.detach(),norm.detach(),*(t.detach() for t in parts)))

    def __call__(self, features, logs, valid):
        self.optimizer.zero_grad(set_to_none=True)
        args = (features,logs,valid)
        if not self.graph_enabled or len(features)!=self.batch:
            result = self.backward(*args)
        else:
            if self.graph is None:
                self.static = tuple(value.clone() for value in args)
                self.backward(*self.static)
                self.optimizer.zero_grad(set_to_none=True)
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.output = self.backward(*self.static)
                self.grads = tuple(p.grad for p in self.params)
            for fixed, current in zip(self.static,args):
                fixed.copy_(current)
            for p, grad in zip(self.params,self.grads):
                p.grad = grad
            self.graph.replay()
            result = self.output
        if not bool(result.isfinite().all()):
            raise FloatingPointError("Nonfinite bar reconstruction update")
        self.optimizer.step()
        return result


class Evaluation:
    def __init__(self, device):
        self.metrics = Metrics(device)
        self.totals = torch.zeros(5,dtype=torch.float64,device=device)
        self.quote = torch.zeros(5,dtype=torch.float64,device=device)

    @torch.no_grad()
    def add(self, teacher, batch, bf16, *, width=1):
        features,logs,valid,raw,original,frames = batch
        out = reconstruct(teacher,features,bf16=bf16)
        objective, parts = loss(teacher,out,logs,valid)
        n = len(raw)
        self.totals.add_(torch.stack((objective,*parts,objective.new_ones(()))).double()*n)
        def grouped(value):
            return value.reshape(n//width,width,*value.shape[1:])

        self.metrics.add(teacher,{k:grouped(v) for k,v in out.items()},grouped(logs),grouped(valid),
                         SimpleNamespace(raw=grouped(raw),valid=grouped(original),frames=frames[::width]),
                         adjacent=False)
        cols = [3,9,15]
        px = out["logs"][:,cols].double().exp()
        truth = raw[:,cols].double()
        observed = valid[:,cols].all(1)
        spread = px[:,2]-px[:,1]
        real_spread = truth[:,2]-truth[:,1]
        gap = px[:,0]-.5*(px[:,1]+px[:,2])
        real_gap = truth[:,0]-.5*(truth[:,1]+truth[:,2])
        self.quote.add_(torch.stack((observed.sum(),torch.where(observed,(gap-real_gap).abs(),0.).sum(),
            torch.where(observed,(spread-real_spread).abs(),0.).sum(), (observed & (spread<0)).sum(),
            (observed & (gap.sign()==real_gap.sign())).sum())))

    def result(self):
        report = self.metrics.result()
        total,price,activity,coord,count = self.totals.tolist()
        n,gap,spread,crossed,hits = self.quote.tolist()
        report.update(loss=total/count,bars=int(count),origins=int(count),
                      price_loss=price/count,activity_loss=activity/count,coordinate_loss=coord/count,
                      midpoint_gap_mae=gap/max(n,1),spread_mae=spread/max(n,1),crossed_quotes=int(crossed),
                      midpoint_gap_direction_pct=100*hits/max(n,1),quote_pairs=int(n))
        if report["nonfinite"]:
            raise FloatingPointError("Failed reconstruction predictions during evaluation")
        return report
