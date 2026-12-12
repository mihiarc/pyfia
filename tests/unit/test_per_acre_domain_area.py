"""Per-acre estimates divide by the area of the whole domain (#146).

``X_ACRE`` is ``X_TOTAL`` over the area ``area()`` estimates for the same
``land_type``, ``area_domain`` and ``plot_domain``: every in-domain condition,
with or without a qualifying tree, with the adjustment factor. Condition
attributes in ``grp_by`` split that area; tree attributes (species, size
class) don't, so their rows add up to the overall per-acre value.

The per-acre standard error is the Bechtold and Patterson ratio-of-means SE
with that area as X. The oracle builds each plot's attribute and area from
FIADB in SQL, the way EVALIDator's numerator and denominator queries do, and
passes them to the shared ratio variance function. Totals and their SEs don't
change.
"""

import duckdb
import polars as pl
import pytest

import pyfia
from pyfia import FIA
from pyfia.estimation.variance import calculate_ratio_of_means_variance

EVALID = 12401


def _run(db_path, estimate):
    with FIA(str(db_path)) as db:
        db.clip_by_evalid(EVALID)
        return estimate(db)


def _area(db_path, **kwargs) -> pl.DataFrame:
    return _run(db_path, lambda db: pyfia.area(db, **kwargs))


@pytest.mark.parametrize(
    ("estimator", "kwargs", "acre_col", "total_col"),
    [
        (pyfia.volume, {}, "VOLCFNET_ACRE", "VOLCFNET_TOTAL"),
        (pyfia.biomass, {}, "BIO_ACRE", "BIO_TOTAL"),
        (pyfia.biomass, {"tree_type": "dead"}, "BIO_ACRE", "BIO_TOTAL"),
        (pyfia.tpa, {"totals": True}, "TPA", "TPA_TOTAL"),
        (pyfia.tpa, {"totals": True}, "BAA", "BAA_TOTAL"),
        (pyfia.volume, {"land_type": "timber"}, "VOLCFNET_ACRE", "VOLCFNET_TOTAL"),
        (
            pyfia.volume,
            {"area_domain": "OWNGRPCD == 40"},
            "VOLCFNET_ACRE",
            "VOLCFNET_TOTAL",
        ),
        (pyfia.biomass, {"tree_domain": "DIA >= 10.0"}, "BIO_ACRE", "BIO_TOTAL"),
    ],
)
def test_per_acre_is_total_over_domain_area(
    fiadb_fixture_path, estimator, kwargs, acre_col, total_col
):
    result = _run(fiadb_fixture_path, lambda db: estimator(db, **kwargs))
    area_kwargs = {k: v for k, v in kwargs.items() if k in ("land_type", "area_domain")}
    forest_area = _area(fiadb_fixture_path, **area_kwargs)["AREA"][0]

    row = result.row(0, named=True)
    assert row[acre_col] == pytest.approx(row[total_col] / forest_area, rel=1e-9)


def test_condition_groups_divide_by_their_own_area(fiadb_fixture_path):
    result = _run(fiadb_fixture_path, lambda db: pyfia.volume(db, grp_by="OWNGRPCD"))
    areas = _area(fiadb_fixture_path, grp_by="OWNGRPCD")
    joined = result.join(areas.select("OWNGRPCD", "AREA"), on="OWNGRPCD")

    assert joined.height == result.height
    for row in joined.iter_rows(named=True):
        assert row["VOLCFNET_ACRE"] == pytest.approx(
            row["VOLCFNET_TOTAL"] / row["AREA"], rel=1e-9
        )


@pytest.mark.parametrize(
    ("estimator", "kwargs", "acre_col"),
    [
        (pyfia.volume, {"by_species": True}, "VOLCFNET_ACRE"),
        (pyfia.biomass, {"by_size_class": True}, "BIO_ACRE"),
        (pyfia.tpa, {"by_size_class": True}, "TPA"),
    ],
)
def test_tree_groups_add_up_to_the_overall_per_acre(
    fiadb_fixture_path, estimator, kwargs, acre_col
):
    grouped = _run(fiadb_fixture_path, lambda db: estimator(db, **kwargs))
    overall = _run(fiadb_fixture_path, lambda db: estimator(db))

    assert grouped[acre_col].sum() == pytest.approx(overall[acre_col][0], rel=1e-9)


@pytest.mark.parametrize("estimator", [pyfia.biomass, pyfia.tpa])
def test_domain_area_leaves_the_cond_cache_alone(fiadb_fixture_path, estimator):
    """The forest-land COND read for the denominator isn't left in the cache,
    where a later land_type="all" call on the same FIA would reuse it."""
    fresh = _area(fiadb_fixture_path, land_type="all")["AREA"][0]

    def after_estimate(db):
        estimator(db)
        return pyfia.area(db, land_type="all")

    assert _run(fiadb_fixture_path, after_estimate)["AREA"][0] == pytest.approx(
        fresh, rel=1e-12
    )


def test_area_domain_on_a_tree_column_raises(fiadb_fixture_path):
    with pytest.raises(ValueError, match="tree_domain"):
        _run(fiadb_fixture_path, lambda db: pyfia.volume(db, area_domain="DIA > 5"))


def test_area_domain_macro_basis_is_not_a_column(fiadb_fixture_path):
    """The review's example: 'MACR' is a value. No fixture plot is macroplot
    based, so there is no land to divide by, but the check must not raise."""
    _run(
        fiadb_fixture_path,
        lambda db: pyfia.volume(db, area_domain="PROP_BASIS == 'MACR'"),
    )


@pytest.mark.parametrize(
    ("area_domain", "same_land"),
    [
        ("PROP_BASIS == 'SUBP'", None),
        ("COALESCE(STDAGE, 0) > 50", "STDAGE > 50"),
    ],
)
def test_area_domain_quoted_values_and_functions_are_not_columns(
    fiadb_fixture_path, area_domain, same_land
):
    """Quoted values and function names aren't column names, so valid COND
    expressions pass the check. (area() itself can't read them, so the area is
    checked against a spelling it can, where there is one.)"""
    result = _run(
        fiadb_fixture_path, lambda db: pyfia.volume(db, area_domain=area_domain)
    )
    row = result.row(0, named=True)
    implied_area = row["VOLCFNET_TOTAL"] / row["VOLCFNET_ACRE"]

    assert 0 < implied_area <= _area(fiadb_fixture_path)["AREA"][0] * (1 + 1e-9)
    if same_land:
        assert implied_area == pytest.approx(
            _area(fiadb_fixture_path, area_domain=same_land)["AREA"][0], rel=1e-9
        )


def test_area_domain_mixing_cond_and_tree_columns_raises(fiadb_fixture_path):
    with pytest.raises(ValueError, match=r"\['DIA'\] are not in COND"):
        _run(
            fiadb_fixture_path,
            lambda db: pyfia.volume(db, area_domain="STDAGE > 50 AND DIA > 5"),
        )


def test_grp_by_cond_column_with_species(fiadb_fixture_path):
    """A COND column splits the area and SPCD doesn't: each (OWNGRPCD, SPCD)
    row divides by its ownership group's whole area, so the species rows of a
    group add up to that group's per-acre value."""
    mixed = _run(
        fiadb_fixture_path,
        lambda db: pyfia.volume(db, grp_by=["OWNGRPCD", "SPCD"]),
    )
    by_group = _run(fiadb_fixture_path, lambda db: pyfia.volume(db, grp_by="OWNGRPCD"))
    areas = _area(fiadb_fixture_path, grp_by="OWNGRPCD")

    joined = mixed.join(areas.select("OWNGRPCD", "AREA"), on="OWNGRPCD")
    assert joined.height == mixed.height
    for row in joined.iter_rows(named=True):
        assert row["VOLCFNET_ACRE"] == pytest.approx(
            row["VOLCFNET_TOTAL"] / row["AREA"], rel=1e-9
        )

    sums = mixed.group_by("OWNGRPCD").agg(pl.col("VOLCFNET_ACRE").sum())
    for row in sums.join(by_group, on="OWNGRPCD", suffix="_group").iter_rows(
        named=True
    ):
        assert row["VOLCFNET_ACRE"] == pytest.approx(
            row["VOLCFNET_ACRE_group"], rel=1e-9
        )


# EVALIDator-style plot values: aboveground live-tree biomass (dry short tons)
# and adjusted forest-land area per plot, with each plot's stratum design.
PLOT_SQL = f"""
WITH strat AS (
    SELECT ppsa.PLT_CN, ps.CN AS STRATUM_CN, ps.ESTN_UNIT_CN, ps.EXPNS,
           ps.ADJ_FACTOR_MICR, ps.ADJ_FACTOR_SUBP, ps.ADJ_FACTOR_MACR,
           ps.P2POINTCNT,
           CAST(ps.P1POINTCNT AS DOUBLE) / eu.P1PNTCNT_EU AS STRATUM_WGT,
           eu.AREA_USED
    FROM POP_PLOT_STRATUM_ASSGN ppsa
    JOIN POP_STRATUM ps ON ps.CN = ppsa.STRATUM_CN
    JOIN POP_ESTN_UNIT eu ON eu.CN = ps.ESTN_UNIT_CN
    WHERE ppsa.EVALID = {EVALID}
),
x AS (
    SELECT c.PLT_CN, SUM(c.CONDPROP_UNADJ * CASE c.PROP_BASIS
               WHEN 'MACR' THEN s.ADJ_FACTOR_MACR ELSE s.ADJ_FACTOR_SUBP END) AS x_i
    FROM COND c JOIN strat s ON s.PLT_CN = c.PLT_CN
    WHERE c.COND_STATUS_CD = 1
    GROUP BY c.PLT_CN
),
y AS (
    SELECT t.PLT_CN, SUM(t.TPA_UNADJ * t.DRYBIO_AG / 2000.0 * CASE
               WHEN t.DIA < 5.0 THEN s.ADJ_FACTOR_MICR
               WHEN t.DIA < COALESCE(TRY_CAST(p.MACRO_BREAKPOINT_DIA AS DOUBLE), 9999)
                   THEN s.ADJ_FACTOR_SUBP
               ELSE s.ADJ_FACTOR_MACR END) AS y_i
    FROM TREE t
    JOIN COND c ON c.PLT_CN = t.PLT_CN AND c.CONDID = t.CONDID
    JOIN PLOT p ON p.CN = t.PLT_CN
    JOIN strat s ON s.PLT_CN = t.PLT_CN
    WHERE c.COND_STATUS_CD = 1 AND t.STATUSCD = 1
      AND t.DIA IS NOT NULL AND t.TPA_UNADJ > 0
    GROUP BY t.PLT_CN
)
SELECT s.PLT_CN, s.STRATUM_CN, s.ESTN_UNIT_CN, s.EXPNS, s.STRATUM_WGT,
       s.AREA_USED, s.P2POINTCNT,
       COALESCE(y.y_i, 0.0) AS y_i, COALESCE(x.x_i, 0.0) AS x_i
FROM strat s
LEFT JOIN y ON y.PLT_CN = s.PLT_CN
LEFT JOIN x ON x.PLT_CN = s.PLT_CN
"""


def test_per_acre_se_is_ratio_of_means_over_domain_area(fiadb_fixture_path):
    with duckdb.connect(str(fiadb_fixture_path), read_only=True) as con:
        plots = con.execute(PLOT_SQL).pl()
    oracle = calculate_ratio_of_means_variance(plots, "y_i", "x_i")

    row = _run(fiadb_fixture_path, lambda db: pyfia.biomass(db)).row(0, named=True)

    assert row["BIO_TOTAL"] == pytest.approx(oracle["total_y"], rel=1e-9)
    assert row["BIO_ACRE"] == pytest.approx(oracle["ratio"], rel=1e-9)
    assert row["BIO_TOTAL_SE"] == pytest.approx(oracle["se_total"], rel=1e-9)
    assert row["BIO_ACRE_SE"] == pytest.approx(oracle["se_ratio"], rel=1e-9)
