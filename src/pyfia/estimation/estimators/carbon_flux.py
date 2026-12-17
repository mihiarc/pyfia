"""
Carbon flux estimation for FIA data.

Calculates net carbon sequestration as:
    Net Carbon Flux = Net_growth_carbon - Removals_carbon

Where each component = Biomass x 0.47 (IPCC standard carbon fraction).
Growth is net growth, which already deducts mortality, so mortality is
reported as a component but not subtracted again.

Positive values indicate net carbon sequestration (carbon sink).
Negative values indicate net carbon emission (carbon source).
"""

from __future__ import annotations

from typing import Any

import polars as pl

from ...constants.columns import TreeColumns
from ...core import FIA
from ..constants import CARBON_FRACTION
from ..variance import calculate_domain_total_variance, join_on_group_keys
from .area import area
from .growth import GrowthEstimator, growth
from .mortality import mortality
from .removals import RemovalsEstimator, removals


def carbon_flux(
    db: str | FIA,
    grp_by: str | list[str] | None = None,
    by_species: bool = False,
    land_type: str = "forest",
    tree_type: str = "gs",
    tree_domain: str | None = None,
    area_domain: str | None = None,
    totals: bool = True,
    variance: bool = True,
    most_recent: bool = False,
    include_components: bool = False,
) -> pl.DataFrame:
    """
    Estimate annual net carbon flux from FIA data.

    Calculates net carbon sequestration as the annual net growth of
    aboveground biomass less the annual biomass removed, converted to carbon:

        Net Carbon Flux = Growth_carbon - Removals_carbon

    ``growth()`` returns *net* growth: in FIA's growth-removals-mortality
    accounting, trees that die are subtracted at their beginning biomass and
    add no ending biomass, so mortality is already deducted. FIA's net change
    in aboveground biomass is therefore net growth minus removals, and
    mortality is not subtracted a second time. It is reported as
    ``MORT_CARBON_TOTAL`` (with ``include_components=True``) for information
    only.

    Positive values indicate net carbon sequestration (carbon sink).
    Negative values indicate net carbon emission (carbon source).

    The standard error is that of the net value itself. Each plot's net
    biomass (its growth less its removals) enters the Bechtold and Patterson
    (2005) variance, so the covariance between growth and removals on the
    same plots is included. With ``tree_type="al"`` and ``land_type="forest"``
    the biomass total and its standard error equal EVALIDator's average
    annual net change of aboveground biomass of trees at least 1 inch
    (snum 2311) times ``CARBON_FRACTION``.

    Parameters
    ----------
    db : str | FIA
        Database connection or path to FIA database.
    grp_by : str or list of str, optional
        Column name(s) to group results by (e.g., 'FORTYPCD', 'OWNGRPCD').
    by_species : bool, default False
        If True, group results by species code (SPCD).
    land_type : {'forest', 'timber'}, default 'forest'
        Land type to include in estimation.
    tree_type : {'gs', 'al'}, default 'gs'
        Tree type: 'gs' for growing stock, 'al' for all live trees.
    tree_domain : str, optional
        SQL-like filter for tree-level filtering.
    area_domain : str, optional
        SQL-like filter for condition-level filtering.
    totals : bool, default True
        If True, include population-level total estimates.
    variance : bool, default True
        If True, include variance estimates.
    most_recent : bool, default False
        If True, filter to most recent evaluation.
    include_components : bool, default False
        If True, include the growth, mortality and removals carbon columns.
        Mortality is informational: net growth already deducts it.

    Returns
    -------
    pl.DataFrame
        Carbon flux estimates with columns:
        - NET_CARBON_FLUX_ACRE: Net carbon per acre (tons C/acre/year)
        - NET_CARBON_FLUX_TOTAL: Total net carbon (tons C/year)
        - NET_CARBON_FLUX_TOTAL_SE: Standard error of the total
        - AREA_TOTAL: Forest area (acres)
        - N_PLOTS: Number of plots
        - YEAR: Representative year

    Notes
    -----
    Per-acre values are calculated as NET_TOTAL / AREA to ensure consistency,
    since growth, mortality, and removals use different base areas internally.
    When grouping by species, every species uses the full area of its domain.
    For example, within an ownership group, all species use that group's area.

    Before the #196 fix, the net value was growth - mortality - removals,
    which counted mortality twice.
    """
    # Normalize grouping columns
    group_cols = _normalize_group_cols(grp_by, by_species)

    # Species is a tree attribute. Only the other groups partition the area.
    area_groups = [col for col in group_cols if col != TreeColumns.SPCD]
    area_result = area(
        db=db,
        grp_by=area_groups or None,
        land_type=land_type,
        area_domain=area_domain,
        most_recent=most_recent,
    )

    # Get biomass totals from each GRM component
    growth_result = growth(
        db=db,
        grp_by=grp_by,
        by_species=by_species,
        land_type=land_type,
        tree_type=tree_type,
        measure="biomass",
        tree_domain=tree_domain,
        area_domain=area_domain,
        totals=True,  # Always need totals
        variance=variance,
        most_recent=most_recent,
    )

    removals_result = removals(
        db=db,
        grp_by=grp_by,
        by_species=by_species,
        land_type=land_type,
        tree_type=tree_type,
        measure="biomass",
        tree_domain=tree_domain,
        area_domain=area_domain,
        totals=True,
        variance=variance,
        most_recent=most_recent,
    )

    # Mortality is reported, not subtracted: net growth already deducts it
    if include_components:
        mortality_result = mortality(
            db=db,
            grp_by=grp_by,
            by_species=by_species,
            land_type=land_type,
            tree_type=tree_type,
            measure="biomass",
            tree_domain=tree_domain,
            area_domain=area_domain,
            totals=True,
            variance=variance,
            most_recent=most_recent,
        )
    else:
        mortality_result = pl.DataFrame()

    net_se = None
    if variance:
        net_se = _net_biomass_se(
            db,
            {
                "grp_by": grp_by,
                "by_species": by_species,
                "by_size_class": False,
                "size_class_type": "standard",
                "land_type": land_type,
                "tree_type": tree_type,
                "measure": "biomass",
                "tree_domain": tree_domain,
                "area_domain": area_domain,
                "totals": True,
                "variance": False,
                "most_recent": most_recent,
                "include_cv": False,
                "remeasure_period": 5.0,
            },
        )

    # Calculate carbon flux
    return _calculate_carbon_flux(
        area_result=area_result,
        growth_result=growth_result,
        mortality_result=mortality_result,
        removals_result=removals_result,
        group_cols=group_cols,
        totals=totals,
        variance=variance,
        include_components=include_components,
        net_se=net_se,
    )


def _net_biomass_se(db: str | FIA, config: dict[str, Any]) -> pl.DataFrame:
    """Standard error of net growth minus removals, from per-plot net values.

    Each plot's net value is its adjusted growth less its adjusted removals,
    so the variance includes the covariance between the two, as in
    EVALIDator's single estimate of net change (snum 2311). Every plot in the
    evaluation enters the variance, zero where a plot has neither growth nor
    removals in the group. Returns the group columns and ``NET_TOTAL_SE``,
    in biomass units.
    """
    plot_values: list[pl.DataFrame] = []
    all_plots: pl.DataFrame | None = None
    group_cols: list[str] = []
    for estimator_class, adjusted_col, sign in (
        (GrowthEstimator, "GROWTH_ADJ", 1.0),
        (RemovalsEstimator, "REMV_ADJ", -1.0),
    ):
        estimator = estimator_class(db, dict(config))
        data = estimator.load_data()
        if data is None:
            continue
        data = estimator.calculate_values(estimator.apply_filters(data))
        agg = estimator.aggregate_results(data)
        group_cols = agg.group_cols
        plot_values.append(
            agg.plot_tree_data.group_by(["PLT_CN", *group_cols]).agg(
                (pl.col(adjusted_col).sum() * sign).alias("y_i")
            )
        )
        if all_plots is None:
            # One row per plot: the columns the GRM variance uses, as in grm_base
            strat_data = estimator._get_stratification_data()
            strat_schema = strat_data.collect_schema().names()
            bp_cols = ["ESTN_UNIT_CN", "STRATUM_WGT", "AREA_USED", "P2POINTCNT"]
            select_cols = ["PLT_CN", "STRATUM_CN", "EXPNS"] + [
                c for c in bp_cols if c in strat_schema
            ]
            all_plots = strat_data.select(select_cols).unique().collect()

    if all_plots is None:
        return pl.DataFrame(schema={"NET_TOTAL_SE": pl.Float64})

    plots = pl.concat(plot_values, how="vertical_relaxed")
    plots = plots.group_by(["PLT_CN", *group_cols]).agg(pl.col("y_i").sum())

    def total_se(group_plots: pl.DataFrame) -> float:
        zero_filled = all_plots.join(
            group_plots.select("PLT_CN", "y_i"), on="PLT_CN", how="left"
        ).with_columns(pl.col("y_i").fill_null(0.0))
        stats = calculate_domain_total_variance(zero_filled, "y_i")
        return float(stats["se_total"])

    if not group_cols:
        return pl.DataFrame({"NET_TOTAL_SE": [total_se(plots)]})

    keys = plots.select(group_cols).unique(maintain_order=True)
    rows = []
    for key in keys.iter_rows(named=True):
        in_group = pl.lit(True)
        for col, val in key.items():
            in_group = in_group & pl.col(col).eq_missing(val)
        rows.append({**key, "NET_TOTAL_SE": total_se(plots.filter(in_group))})
    return pl.DataFrame(rows, schema={**keys.schema, "NET_TOTAL_SE": pl.Float64})


def _normalize_group_cols(
    grp_by: str | list[str] | None, by_species: bool
) -> list[str]:
    """Normalize grouping columns to a list."""
    group_cols: list[str] = []

    if grp_by:
        if isinstance(grp_by, str):
            group_cols = [grp_by]
        else:
            group_cols = list(grp_by)

    if by_species and TreeColumns.SPCD not in group_cols:
        group_cols.append(TreeColumns.SPCD)

    return group_cols


def _calculate_carbon_flux(
    area_result: pl.DataFrame,
    growth_result: pl.DataFrame,
    mortality_result: pl.DataFrame,
    removals_result: pl.DataFrame,
    group_cols: list[str],
    totals: bool,
    variance: bool,
    include_components: bool,
    net_se: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Calculate net carbon flux from component estimates.

    ``net_se`` holds the standard error of net growth minus removals in
    biomass units (``NET_TOTAL_SE``, with the group columns), from
    ``_net_biomass_se``. Without it the SE columns are null.
    """
    # Handle empty results
    if growth_result.is_empty() or area_result.is_empty():
        return _empty_result(group_cols, totals, variance, include_components)

    # No grouping: simple scalar calculation
    if not group_cols:
        return _scalar_flux(
            area_result,
            growth_result,
            mortality_result,
            removals_result,
            totals,
            variance,
            include_components,
            net_se,
        )

    # With grouping: join and calculate
    return _grouped_flux(
        area_result,
        growth_result,
        mortality_result,
        removals_result,
        group_cols,
        totals,
        variance,
        include_components,
        net_se,
    )


def _scalar_flux(
    area_result: pl.DataFrame,
    growth_result: pl.DataFrame,
    mortality_result: pl.DataFrame,
    removals_result: pl.DataFrame,
    totals: bool,
    variance: bool,
    include_components: bool,
    net_se: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Calculate carbon flux without grouping."""
    # Get totals (biomass in tons)
    growth_total = _safe_get(growth_result, "GROWTH_TOTAL", 0.0)
    mort_total = _safe_get(mortality_result, "MORT_TOTAL", 0.0)
    remv_total = _safe_get(removals_result, "REMOVALS_TOTAL", 0.0)
    forest_area = _safe_get(area_result, "AREA", 0.0)

    # Convert to carbon
    growth_c = growth_total * CARBON_FRACTION
    mort_c = mort_total * CARBON_FRACTION
    remv_c = remv_total * CARBON_FRACTION

    # Net flux = net growth - removals (net growth already deducts mortality)
    net_total = growth_c - remv_c
    net_acre = net_total / forest_area if forest_area > 0 else 0.0

    result: dict[str, list[float | int | None]] = {
        "NET_CARBON_FLUX_ACRE": [net_acre],
        "AREA_TOTAL": [forest_area],
    }

    if totals:
        result["NET_CARBON_FLUX_TOTAL"] = [net_total]

    if variance:
        # SE of the net value, from per-plot net biomass (covariance included)
        total_se: float | None = None
        if net_se is not None and not net_se.is_empty():
            total_se = float(net_se["NET_TOTAL_SE"][0]) * CARBON_FRACTION

        if totals:
            result["NET_CARBON_FLUX_TOTAL_SE"] = [total_se]

        # Per-acre SE
        if forest_area > 0 and total_se is not None:
            acre_se = total_se / forest_area
            result["NET_CARBON_FLUX_ACRE_SE"] = [acre_se]
            cv_value: float | None = (
                abs(acre_se / net_acre) * 100 if net_acre != 0 else None
            )
            result["NET_CARBON_FLUX_CV"] = [cv_value]
        else:
            result["NET_CARBON_FLUX_ACRE_SE"] = [None]
            result["NET_CARBON_FLUX_CV"] = [None]

    if include_components:
        result["GROWTH_CARBON_TOTAL"] = [growth_c]
        result["MORT_CARBON_TOTAL"] = [mort_c]
        result["REMV_CARBON_TOTAL"] = [remv_c]

    # Metadata
    result["N_PLOTS"] = [int(_safe_get(growth_result, "N_PLOTS", 0))]
    result["YEAR"] = [int(_safe_get(growth_result, "YEAR", 2023))]

    return pl.DataFrame(result)


def _grouped_flux(
    area_result: pl.DataFrame,
    growth_result: pl.DataFrame,
    mortality_result: pl.DataFrame,
    removals_result: pl.DataFrame,
    group_cols: list[str],
    totals: bool,
    variance: bool,
    include_components: bool,
    net_se: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Calculate carbon flux with grouping."""
    # Select relevant columns from each result
    # Area column is named "AREA" in area estimator output, rename to AREA_TOTAL
    area_cols = [c for c in group_cols if c in area_result.columns]
    if "AREA" in area_result.columns:
        area_df = area_result.select(area_cols + ["AREA"]).rename(
            {"AREA": "AREA_TOTAL"}
        )
    else:
        area_df = area_result.select(
            [c for c in area_cols + ["AREA_TOTAL"] if c in area_result.columns]
        )

    growth_cols = [c for c in group_cols if c in growth_result.columns] + [
        "GROWTH_TOTAL",
        "N_PLOTS",
        "YEAR",
    ]
    growth_df = growth_result.select(
        [c for c in growth_cols if c in growth_result.columns]
    )

    # Mortality is only a reported component, so it may not have been computed
    mort_cols = [c for c in group_cols if c in mortality_result.columns] + [
        "MORT_TOTAL"
    ]
    mort_df = mortality_result.select(
        [c for c in mort_cols if c in mortality_result.columns]
    )

    remv_cols = [c for c in group_cols if c in removals_result.columns] + [
        "REMOVALS_TOTAL"
    ]
    remv_df = removals_result.select(
        [c for c in remv_cols if c in removals_result.columns]
    )

    # Cast group columns to consistent types
    for col in group_cols:
        for df_name, df in [
            ("area", area_df),
            ("growth", growth_df),
            ("mort", mort_df),
            ("remv", remv_df),
        ]:
            if col in df.columns:
                if df_name == "area":
                    area_df = df.with_columns(pl.col(col).cast(pl.Int64))
                elif df_name == "growth":
                    growth_df = df.with_columns(pl.col(col).cast(pl.Int64))
                elif df_name == "mort":
                    mort_df = df.with_columns(pl.col(col).cast(pl.Int64))
                else:
                    remv_df = df.with_columns(pl.col(col).cast(pl.Int64))

    if area_cols:
        result = join_on_group_keys(growth_df, area_df, area_cols)
    else:
        # Species alone: attach the single domain area to every species.
        result = growth_df.join(area_df, how="cross")

    join_cols = [c for c in group_cols if c in growth_df.columns]
    if join_cols:
        if join_cols[0] in mort_df.columns:
            result = join_on_group_keys(result, mort_df, join_cols)
        if join_cols[0] in remv_df.columns:
            result = join_on_group_keys(result, remv_df, join_cols)

    if "MORT_TOTAL" not in result.columns:
        result = result.with_columns(pl.lit(0.0).alias("MORT_TOTAL"))

    # Fill nulls
    result = result.with_columns(
        [
            pl.col("GROWTH_TOTAL").fill_null(0.0),
            pl.col("MORT_TOTAL").fill_null(0.0),
            pl.col("REMOVALS_TOTAL").fill_null(0.0),
            pl.col("AREA_TOTAL").fill_null(0.0),
        ]
    )

    # Calculate carbon totals
    result = result.with_columns(
        [
            (pl.col("GROWTH_TOTAL") * CARBON_FRACTION).alias("_growth_c"),
            (pl.col("MORT_TOTAL") * CARBON_FRACTION).alias("_mort_c"),
            (pl.col("REMOVALS_TOTAL") * CARBON_FRACTION).alias("_remv_c"),
        ]
    )

    # Net carbon flux: net growth already deducts mortality
    result = result.with_columns(
        [(pl.col("_growth_c") - pl.col("_remv_c")).alias("NET_CARBON_FLUX_TOTAL")]
    )

    # Per-acre (from total / area)
    result = result.with_columns(
        [
            pl.when(pl.col("AREA_TOTAL") > 0)
            .then(pl.col("NET_CARBON_FLUX_TOTAL") / pl.col("AREA_TOTAL"))
            .otherwise(0.0)
            .alias("NET_CARBON_FLUX_ACRE"),
        ]
    )

    # Variance: SE of the net value, from per-plot net biomass
    if variance:
        if net_se is not None and not net_se.is_empty():
            # Align the SE's group columns to the result's dtypes for the join
            net_se = net_se.with_columns(
                [
                    pl.col(c).cast(result.schema[c])
                    for c in group_cols
                    if c in net_se.columns and c in result.columns
                ]
            ).with_columns(
                (pl.col("NET_TOTAL_SE") * CARBON_FRACTION).alias(
                    "NET_CARBON_FLUX_TOTAL_SE"
                )
            )
            result = join_on_group_keys(
                result,
                net_se.select([*group_cols, "NET_CARBON_FLUX_TOTAL_SE"]),
                group_cols,
            )
        else:
            result = result.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("NET_CARBON_FLUX_TOTAL_SE")
            )

        result = result.with_columns(
            [
                pl.when(pl.col("AREA_TOTAL") > 0)
                .then(pl.col("NET_CARBON_FLUX_TOTAL_SE") / pl.col("AREA_TOTAL"))
                .otherwise(None)
                .alias("NET_CARBON_FLUX_ACRE_SE"),
                pl.when(pl.col("NET_CARBON_FLUX_ACRE").abs() > 0)
                .then(
                    (
                        pl.col("NET_CARBON_FLUX_TOTAL_SE")
                        / pl.col("AREA_TOTAL")
                        / pl.col("NET_CARBON_FLUX_ACRE").abs()
                    )
                    * 100
                )
                .otherwise(None)
                .alias("NET_CARBON_FLUX_CV"),
            ]
        )

    # Select output columns
    output_cols = group_cols + ["NET_CARBON_FLUX_ACRE", "AREA_TOTAL"]

    if totals:
        output_cols.append("NET_CARBON_FLUX_TOTAL")

    if variance:
        if "NET_CARBON_FLUX_ACRE_SE" in result.columns:
            output_cols.append("NET_CARBON_FLUX_ACRE_SE")
        if "NET_CARBON_FLUX_CV" in result.columns:
            output_cols.append("NET_CARBON_FLUX_CV")
        if totals and "NET_CARBON_FLUX_TOTAL_SE" in result.columns:
            output_cols.append("NET_CARBON_FLUX_TOTAL_SE")

    if include_components:
        result = result.with_columns(
            [
                pl.col("_growth_c").alias("GROWTH_CARBON_TOTAL"),
                pl.col("_mort_c").alias("MORT_CARBON_TOTAL"),
                pl.col("_remv_c").alias("REMV_CARBON_TOTAL"),
            ]
        )
        output_cols.extend(
            ["GROWTH_CARBON_TOTAL", "MORT_CARBON_TOTAL", "REMV_CARBON_TOTAL"]
        )

    if "N_PLOTS" in result.columns:
        output_cols.append("N_PLOTS")
    if "YEAR" in result.columns:
        output_cols.append("YEAR")

    output_cols = [c for c in output_cols if c in result.columns]
    return result.select(output_cols)


def _empty_result(
    group_cols: list[str],
    totals: bool,
    variance: bool,
    include_components: bool,
) -> pl.DataFrame:
    """Return empty DataFrame with correct schema."""
    schema: dict[str, Any] = {col: pl.Int64 for col in group_cols}
    schema["NET_CARBON_FLUX_ACRE"] = pl.Float64
    schema["AREA_TOTAL"] = pl.Float64

    if totals:
        schema["NET_CARBON_FLUX_TOTAL"] = pl.Float64

    if variance:
        schema["NET_CARBON_FLUX_ACRE_SE"] = pl.Float64
        schema["NET_CARBON_FLUX_CV"] = pl.Float64
        if totals:
            schema["NET_CARBON_FLUX_TOTAL_SE"] = pl.Float64

    if include_components:
        schema["GROWTH_CARBON_TOTAL"] = pl.Float64
        schema["MORT_CARBON_TOTAL"] = pl.Float64
        schema["REMV_CARBON_TOTAL"] = pl.Float64

    schema["N_PLOTS"] = pl.Int64
    schema["YEAR"] = pl.Int64

    return pl.DataFrame(schema=schema)


def _safe_get(df: pl.DataFrame, col: str, default: float = 0.0) -> float:
    """Safely get first value from column."""
    if df.is_empty() or col not in df.columns:
        return default
    val = df[col][0]
    return float(val) if val is not None else default
