"""Attach a sealed origin index without rewriting session payloads."""
import polars as pl

from ..phase2_v5.unique_data import UniqueRelease, load_unique_release, read_session
from .input_eligibility import EligibilityIndex


SOURCE_FIELDS = ("path", "sha", "source_candidates", "source_eligible", "ordinal", "input_accepted", "eligible")


class EligibleRelease(UniqueRelease):
    def __init__(self, root, rows, index, locality):
        super().__init__(root, rows, locality)
        self.index = index

    def with_rows(self, rows):
        return EligibleRelease(self.root, rows, self.index, self.locality)

    def iter_load(self, split, start):
        visit = self.rows.with_row_index("index").filter((pl.col("index") >= start) & (pl.col("split") == split))
        for i, *row in visit.select("index", *SOURCE_FIELDS).iter_rows():
            yield i, row

    def load(self, index, row):
        path, sha, candidates, original, ordinal, input_accepted, accepted = row
        # All-eligible sessions use the existing read path and avoid an index
        # lookup. Partial sessions gather origins after the full pool is read.
        mask = self.index.read(ordinal, path, candidates) if input_accepted != candidates else None
        return index, read_session(self.root/path, sha, candidates, original, input_mask=mask, accepted=accepted)


def load_eligible_release(certificate, sidecar, locality):
    parent, release = load_unique_release(certificate)
    index = EligibilityIndex(sidecar, release["hash"])
    try:
        if index.seal["parent_catalog_sha256"] != release["catalog_sha256"]:
            raise ValueError("Eligibility index binds a different catalog")
        source = parent.rows.with_row_index("ordinal").rename(
            {"candidates": "source_candidates", "eligible": "source_eligible"})
        counts = pl.DataFrame(index.db.execute(
            "SELECT ordinal,path,split,candidates,accepted FROM masks ORDER BY ordinal").fetchall(),
            schema=["ordinal", "bound_path", "bound_split", "bound_candidates", "input_accepted"], orient="row")
        bound = source.hstack(counts.drop("ordinal"))
        columns = ("path", "split", "source_candidates")
        if (len(source) != len(counts) or
                counts["ordinal"].to_list() != list(range(len(counts))) or
                bound.select(pl.any_horizontal(pl.col(col) != pl.col(b) for col, b in
                    zip(columns, ("bound_path", "bound_split", "bound_candidates"))).any()).item()):
            raise ValueError("Eligibility index session identities differ")
        if bound.select(((pl.col("input_accepted") < 0) |
                         (pl.col("input_accepted") > pl.col("source_candidates"))).any()).item():
            raise ValueError("Invalid eligibility count")
        # Only sessions with both filters active need an exact intersection.
        overlap = {}
        for row in bound.filter((pl.col("source_candidates") != pl.col("source_eligible"))
                                & (pl.col("input_accepted") != pl.col("source_candidates"))).iter_rows(named=True):
            mask = index.read(row["ordinal"], row["path"], row["source_candidates"])
            session = read_session(parent.root/row["path"], row["sha"], row["source_candidates"],
                                   row["source_eligible"], input_mask=mask)
            overlap[row["ordinal"]] = len(session.origins)
        bound = bound.with_columns(pl.min_horizontal("source_eligible", "input_accepted")
                                   .alias("eligible")).drop("bound_path", "bound_split", "bound_candidates")
        if overlap:
            bound = bound.with_columns(pl.col("ordinal").replace_strict(overlap, default=pl.col("eligible"))
                                       .alias("eligible"))
        valid = bound.filter(pl.col("eligible") > 0).with_columns(candidates=pl.col("eligible"))
        counts = bound.group_by("split").agg(
            pl.sum("source_candidates", "source_eligible", "input_accepted", "eligible"),
            (pl.col("eligible") > 0).sum().alias("sessions")).sort("split").to_dicts()
        return EligibleRelease(parent.root, valid, index, locality), release, counts
    except BaseException:
        index.close()
        raise
