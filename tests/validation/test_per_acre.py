"""Per-acre estimates validation against EVALIDator's ratio estimates (#146).

EVALIDator's per-acre value is the attribute total over the area of the whole
domain (``sdenom=2``, forest land), so the numerator and the area are both
estimated from every plot and the ratio's SE carries their covariance. Each
``*_ACRE`` value and its SE must equal ``RATIO_ESTIMATE`` and ``RATIO_SE``,
overall, by ownership group and for an ``area_domain``.
"""

import pytest

from pyfia import FIA, biomass, tpa, volume

from .conftest import (
    GEORGIA_EVALID,
    GEORGIA_STATE_CODE,
    GEORGIA_YEAR,
    se_values_match,
    values_match,
)

FOREST_AREA_SNUM = 2
PRIVATE = 40

# OWNGRPCD -> the words EVALIDator's group label ("0001 National Forest", ...)
# carries for it.
OWNGRP_LABELS = {
    10: "national forest",
    20: "other federal",
    30: "state and local",
    40: "private",
}

# id, estimator, kwargs, ACRE column, EVALIDator numerator snum
ESTIMATORS = [
    ("biomass", biomass, {"tree_type": "live"}, "BIO_ACRE", 10),
    ("tpa", tpa, {"tree_type": "live"}, "TPA", 4),
    ("volume", volume, {"tree_type": "gs", "vol_type": "net"}, "VOLCFNET_ACRE", 15),
]
IDS = [e[0] for e in ESTIMATORS]


def _ratio(evalidator_client, snum, **kwargs):
    """EVALIDator's ratio estimates (RATIO_ESTIMATE, RATIO_SE) for `snum` / area."""
    data = evalidator_client._make_request(
        snum=snum,
        state_code=GEORGIA_STATE_CODE,
        year=GEORGIA_YEAR,
        sdenom=FOREST_AREA_SNUM,
        cselected="None",
        **kwargs,
    )
    return data["estimates"]


@pytest.mark.parametrize("_id, estimator, kw, col, snum", ESTIMATORS, ids=IDS)
class TestPerAcreRatio:
    def test_overall(self, fia_db, evalidator_client, _id, estimator, kw, col, snum):
        with FIA(fia_db) as db:
            db.clip_by_evalid(GEORGIA_EVALID)
            result = estimator(db, land_type="forest", **kw)
        (ev,) = _ratio(evalidator_client, snum, rselected="Total")

        assert values_match(result[col][0], ev["RATIO_ESTIMATE"], rel_tol=1e-9)
        assert se_values_match(result[f"{col}_SE"][0], ev["RATIO_SE"], rel_tol=1e-6)

    def test_by_ownership_group(
        self, fia_db, evalidator_client, _id, estimator, kw, col, snum
    ):
        """Condition groups divide by their own area, as EVALIDator's do."""
        with FIA(fia_db) as db:
            db.clip_by_evalid(GEORGIA_EVALID)
            result = estimator(db, land_type="forest", grp_by="OWNGRPCD", **kw)
        evs = _ratio(evalidator_client, snum, rselected="Ownership group")

        # Match each EVALIDator group to a pyFIA group by its label, not by
        # row position.
        groups = {row["OWNGRPCD"]: row for row in result.iter_rows(named=True)}
        assert sorted(groups) == sorted(OWNGRP_LABELS)
        assert len(evs) == len(OWNGRP_LABELS)
        for ev in evs:
            label = ev["GRP1"].lower()
            (code,) = [c for c, name in OWNGRP_LABELS.items() if name in label]
            row = groups[code]
            assert values_match(row[col], ev["RATIO_ESTIMATE"], rel_tol=1e-9), label
            assert se_values_match(row[f"{col}_SE"], ev["RATIO_SE"], rel_tol=1e-6), (
                label
            )

    def test_area_domain(
        self, fia_db, evalidator_client, _id, estimator, kw, col, snum
    ):
        """An area_domain defines the area the value divides by (private land)."""
        with FIA(fia_db) as db:
            db.clip_by_evalid(GEORGIA_EVALID)
            result = estimator(
                db, land_type="forest", area_domain=f"OWNGRPCD == {PRIVATE}", **kw
            )
        (ev,) = _ratio(
            evalidator_client,
            snum,
            rselected="Total",
            strFilter=f"COND.OWNGRPCD = {PRIVATE}",
        )

        assert values_match(result[col][0], ev["RATIO_ESTIMATE"], rel_tol=1e-9)
        assert se_values_match(result[f"{col}_SE"][0], ev["RATIO_SE"], rel_tol=1e-6)
