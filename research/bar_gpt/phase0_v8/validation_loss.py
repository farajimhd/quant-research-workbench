"""Keep V8's checkpoint objective distinct from the legacy Phase 0 diagnostic."""

import math

from . import geometry


def objective_from_terms(report):
    value = .5*(report["price_loss"] + report["activity_loss"]) + .1*report["coordinate_loss"]
    if "body_loss" in report:
        value += (geometry.BODY_WEIGHT * report["body_loss"] + geometry.WICK_WEIGHT * report["wick_loss"]
                  + geometry.OHLC_WEIGHT * report["ohlc_loss"])
    if not math.isfinite(value):
        raise ValueError("Nonfinite V8 validation objective")
    if "objective_loss" in report:
        exact = report["objective_loss"]
        if not math.isclose(exact,value,rel_tol=1e-6,abs_tol=1e-9):
            raise ValueError("V8 objective differs from its saved components")
        return exact
    return value


def repair_report(report):
    """Normalize a historical report and keep the legacy diagnostic available."""
    value = objective_from_terms(report)
    return dict(report,loss=value,objective_loss=value,
                legacy_reconstruction_loss=report.get("legacy_reconstruction_loss",report["loss"]))
