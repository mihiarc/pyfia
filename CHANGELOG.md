# Changelog

All notable changes to pyFIA will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- **The `*_ACRE` values of `volume()`, `biomass()`, `tpa()` and the NSVB carbon estimators (`live_tree()`, `standing_dead()`) change** (#146). They divided each total by `Σ CONDPROP_UNADJ × EXPNS` over the conditions with at least one qualifying tree, without the adjustment factor. That is smaller than the land the total describes, so per-acre values ran high, and EVALIDator's don't. The denominator is now the area of the whole domain, as `area()` estimates it for the same `land_type`, `area_domain` and `plot_domain`: every in-domain condition, with or without a tree, with its adjustment factor. So `X_ACRE × area == X_TOTAL`, as in EVALIDator, and the per-acre values equal EVALIDator's ratio estimates with their SEs. **Per-acre values and their SEs change. Totals and their SEs don't.**
  - On Georgia EVALID 132301 (forest land): aboveground live-tree biomass is 55.6670 dry tons per acre (was 59.0519, SE 0.5593, was 0.5674); live trees per acre 583.768 (was 619.265, SE 7.526, was 7.680); growing-stock net volume 1,817.48 cu ft per acre (was 1,956.02, SE 22.03, was 22.84). They equal EVALIDator's ratios of snums 10, 4 and 15 to snum 2, SEs included. Live-tree carbon is 26.690 tC per acre (was 28.313) and standing dead carbon 0.654 (was 1.335).
  - By `OWNGRPCD`, live biomass per acre goes from 101.06 to 100.07 on national forest and from 57.07 to 53.66 on private land; every group's value and SE equal EVALIDator's.
  - Condition attributes in `grp_by` (`OWNGRPCD`, `FORTYPCD`, …) split the area, so each group divides by its own area; they match EVALIDator's ratio estimates by ownership group. Tree attributes (`by_species`, `by_size_class`, `SPCD`) don't split it: each species or size-class row is now per acre of the whole domain, and the rows add up to the overall per-acre value. They used to be per acre of the conditions where that species or size class occurs.
  - The per-acre SE is the ratio-of-means SE with the same area as X (Bechtold & Patterson 2005, section 4.2).
  - `area_domain` must name COND columns, since it defines the land the per-acre values divide by. A TREE-only column there (`area_domain="DIA > 5"`) now raises `ValueError` and points to `tree_domain`; it used to filter trees and leave the denominator to the conditions that kept one.
  - Growth, mortality and removals (`*_ACRE` of the GRM estimators) and `carbon_pool()` still divide by the tree-bearing area. Which evaluation's area they should divide by needs its own decision.

### Tests
- EVALIDator validation tests compare the per-acre value and SE of `biomass()`, `tpa()` and `volume()` with EVALIDator's ratio estimates (snums 10, 4 and 15 over snum 2) on Georgia EVALID 132301: overall, by ownership group and for an `area_domain` of private land.
- Per-acre values equal the total over `area()` for live and dead trees, timberland, `area_domain`, `tree_domain`, condition groups and tree groups, on the Alabama fixture. The per-acre SE matches an oracle built in SQL the way EVALIDator's numerator and denominator queries are.

## [1.10.0] - 2026-12-11

The scalar NSVB reference implementation leaves the package, which removes
ten names from `pyfia.carbon.nsvb`. Estimates don't change.

### Removed
- **The scalar NSVB reference implementation is no longer in the package** (#127). `pyfia.carbon.nsvb` no longer exports `predict_tree_biomass`, `model_1`, `model_2`, `model_4`, `model_5_jenkins`, `harmonize_components`, `Coefficients`, `TreeBiomassResult`, `lookup_coefficients` or `ecosubcd_to_division`. They were a second, tree-at-a-time implementation used only to cross-check the vectorized pipeline, and now live in the test suite (`tests/nsvb_oracle.py`). Estimates don't change: `live_tree()` and `standing_dead()` use `compute_nsvb_biomass` and `compute_nsvb_dead_biomass`, as before. **Code that imported any of these names from `pyfia.carbon.nsvb` must switch to the vectorized functions.**

## [1.9.0] - 2026-12-07

pyFIA now records where a database's data came from, builds dated FIADB
snapshots and checks FIA DataMart for changes, because DataMart can change
data within a release without changing its label. Removals and mortality
report aboveground biomass, and `carbon_flux()` no longer subtracts mortality
twice.

### Added
- **`download()` stamps where its data came from** into every database it builds, as the table `PYFIA_PROVENANCE`: each DataMart file's URL, Last-Modified date, size and ETag (at the start and end of the download), SHA-256, and each archived table's size and CRC-32, with the pyFIA version and build time. DataMart can change data within a FIADB release without changing the release label, so this identifies the data a database holds. `pyfia.downloader.read_provenance()` reads it, and `FIA.provenance()` reports the files as `datamart_files`.
- **`pyfia.snapshot` and the `pyfia-snapshot` command** build dated, immutable FIADB snapshots (`<root>/<release>/<date>/<ST>.duckdb` with a `manifest.json`) and check FIA DataMart for changes since a snapshot or an earlier check: the FIADB release, each state's evaluation groups, FIA's update history, and the size and CRC-32 of every table in every state's archive, read from the archive's ZIP directory with one range request. `pyfia-snapshot diff` compares two snapshots.
- **A weekly DataMart watch** (`.github/workflows/datamart-watch.yml`) runs the check against all states and opens or comments on a `datamart-change` issue when DataMart changes.

### Changed
- **`removals()` and `mortality()` with `measure="biomass"` return aboveground biomass** (`DRYBIO_AG`) from `TREE_GRM_MIDPT` (#172). They summed `DRYBIO_BOLE + DRYBIO_BRANCH`, bole wood and branches, which leaves out bole bark, stump and top. `growth(measure="biomass")` already used `DRYBIO_AG`. On Georgia EVALID 132303 with `land_type="forest"`, all-live removals are 38,129,439.8 dry tons/yr (was 29,093,738.1) and mortality 19,089,365.1 (was 13,154,440.8), equal to EVALIDator snums 369 and 335 with their SEs; with `tree_type="al5"` they equal snums 2674 and 2637. **Biomass totals of removals and mortality increase**, and so do the mortality and removals components of `carbon_flux()` (its net, see Fixed). With `tree_type="gs"` they equal snums 370 and 336 (forest land) and 373 and 339 (timberland).

### Fixed
- **`carbon_flux()` subtracted mortality twice** (#196). `growth()` is net growth, which already deducts mortality (a tree that dies is subtracted at its beginning biomass and adds no ending biomass), so FIA's net change is net growth minus removals. `NET_CARBON_FLUX_TOTAL` is now `GROWTH_CARBON_TOTAL - REMV_CARBON_TOTAL`; `MORT_CARBON_TOTAL` is still returned with `include_components=True`, as a reported component that is not subtracted. **Net flux values increase.**
- **The standard error of `carbon_flux()`'s net is now that of the net itself.** It was the root of the summed component variances, which ignores that growth and removals are measured on the same plots. Each plot's growth less its removals now enters the variance, so the covariance is included. `mortality()` is no longer run unless `include_components=True`.
- With `land_type="forest"` and `tree_type="al"`, the net aboveground biomass (`NET_CARBON_FLUX_TOTAL / 0.47`) and its standard error equal EVALIDator's average annual net change of aboveground biomass (snum 2311), on Georgia EVALID 132303 (12,933,040 dry tons/yr, SE 1,767,065), Oregon EVALID 412203 and Rhode Island EVALID 442503.

Combined effect of the two changes on Georgia EVALID 132303, in tC/yr (net of `carbon_flux()`):

| `tree_type` | 1.8.0 | #172 alone | with both fixes |
|---|---|---|---|
| `"gs"` (default) | +4,328,930 | +746,828 | +6,063,160 |
| `"al"` | +4,142,721 | −2,893,473 | +6,078,529 |

### Tests
- EVALIDator validation tests cover the aboveground biomass of growing-stock removals and mortality (snums 370, 336, 373 and 339) and `carbon_flux()`'s net change of aboveground biomass, total and standard error (snum 2311), for Georgia and Oregon.

## [1.8.0] - 2026-11-02

Mortality gets FIA's volume for saplings, a green-weight measure, a working
sawlog measure, and design-based standard errors for any per-tree value the
caller defines, such as a dollar value.

### Added
- **`mortality(measure="total_stem")`: sound total-stem wood volume**, ground to tip (`VOLTSSND`), the volume FIADB computes for trees at least 1 inch, saplings included. With `tree_type="al"` and woodland species left out, it matches EVALIDator snums 11159 (forest land) and 11160 (timberland), totals and standard errors, on Georgia EVALID 132303. EVALIDator has no mortality attribute for gross total-stem volume (`VOLTSGRS`); read it with `mortality_trees(columns="VOLTSGRS")`.
- **`mortality(measure="green_weight")`: green weight of bole wood and bark**, in green short tons: `DRYBIO_BOLE` and `DRYBIO_BOLE_BARK` raised by the species' `MC_PCT_GREEN_WOOD` and `MC_PCT_GREEN_BARK` from `REF_SPECIES`. EVALIDator has no green-weight attribute, so it is validated against the same formula in SQL. It raises, naming the species, if a tree with dry biomass belongs to a species with no moisture content.
- **`mortality_trees()` and `domain_total()`: standard errors for a value you define per tree.** `mortality_trees()` returns one row per dying tree with its stratum keys, its adjusted annual mortality per acre (`TPA_ADJ`) and any `columns` you ask for from `TREE_GRM_MIDPT`, `COND`, `PLOT` or `TREE`. Add a per-tree value and grouping columns of your own, and `domain_total()` returns each group's total and Bechtold and Patterson standard error, with every plot in the evaluation in the variance (zero where a plot has no tree in the group). Given one of `mortality()`'s own measures it reproduces `mortality()`'s totals, standard errors and counts.

### Fixed
- **`mortality(measure="sawlog")` and `measure="count"` raised `Invalid measure`.** The validator didn't list them, though the estimator computes both. Sawlog volume now matches EVALIDator snums 216 and 222 with `tree_type="sl"` on Georgia EVALID 132303.
- **`mortality(measure="carbon")` returned tree counts.** It passed the validator but had no carbon branch, so it fell through to the tree count. It now raises and points to `measure="biomass"`.
- The `mortality()` docstring said FIA computes no volume for trees under 5 inches, and that `as_rate=True` returns mortality divided by live trees. `MORT_RATE` is annual mortality per acre, equal to `MORT_ACRE`.

### Tests
- The Alabama fixture keeps `TREE_GRM_MIDPT`'s `VOLTSSND`, `VOLTSGRS` and `DRYBIO_BOLE_BARK`, and every `mortality()` measure is tested through the public function.
- EVALIDator validation tests cover mortality's sawlog volume (snums 216 and 222) and sound total-stem volume (snums 11159 and 11160).

## [1.7.0] - 2026-09-29

A tree type for EVALIDator's all-live trees at least 5 inches in the
GRM estimators, next to the at-least-1-inch population of `tree_type="al"`.

### Added
- **`tree_type="al5"`: all live trees at least 5 inches** (#173) in `growth()`, `mortality()` and `removals()`, `panel(level="tree")` and `tree_intervals(tree_basis="al5")`. It reads the `SUBP_*_AL_*` columns of `TREE_GRM_COMPONENT`, EVALIDator's population for its estimates of trees at least 5 inches d.b.h./d.r.c., with no midpoint-diameter filter, as in EVALIDator's SQL. It is not `tree_type="al"` limited to 5 inches: `"al"` reads the microplot columns (#167), where a tree that grew past 5 inches on the microplot keeps the microplot's expansion. On Georgia EVALID 132303 it matches EVALIDator snums 901 and 904 (mortality in trees), 907 and 910 (removals in trees) and 2635 and 2636 (net growth of aboveground biomass), and reproduces 1.4.x's `tree_type="al"` exactly.

### Fixed
- The `removals()` docstring listed `measure="count"`, which the validator rejects. It now lists `"volume"`, `"biomass"` and `"tpa"`.
- The `panel()` docstring said all-live trees use the `SUBP_` columns; `tree_type="live"` has read the `MICR_` columns since 1.5.0 (#167).

### Tests
- EVALIDator validation tests cover all-live trees at least 5 inches: growth, mortality and removals directly, and the aboveground biomass of mortality and removals (snums 2637 and 2674) through EVALIDator's formula.

## [1.6.0] - 2026-09-27

Downloads load every table with FIADB's own column types, and the unit-level
builders return those types whatever database they read.

### Changed
- **`download()` stores FIADB's column types** (#178). Each DataMart CSV used to load with types guessed from its first rows, so one column could be text in one state's database and a number in another's, and 23-digit CNs were rounded into floats. Tables now load with the types in the new `pyfia.constants.fiadb_schema`, generated by `scripts/gen_fiadb_schema.py` from DataMart's SQLite export: every CN column is text, codes and counts are integers, measurements are floats and dates are timestamps. **Databases downloaded with 1.6.0 store CNs as text** where earlier ones mostly stored integers.
- **A download fails instead of dropping data** (#178). A value that doesn't fit its column's type (including a fractional value in an integer column, which DuckDB would otherwise round), a table that fails to import, or a network error now raises `DownloadError`/`NetworkError` and discards the partial database. Rows used to be skipped and failed tables only logged. Merged multi-state databases append each state by column name.
- **Every download includes the reference tables** (#178): all of `FIADB_REFERENCE.zip`, and `COUNTY` among the common tables, so `pyfia.reference` lookups (`owner_group`, `survey_unit`, `county`, `species_group`) work on a downloaded database. `DataMartClient.download_reference_tables()` keeps every table in the archive by default.
- **`download(common=False)` fetches each state's DataMart archive** (`{STATE}_CSV.zip`, new `DataMartClient.download_state_archive()`), one request that holds exactly the tables DataMart publishes for the state. Subsets (`common=True`, `tables=`) still download table by table.
- **`ALL_TABLES` and `REFERENCE_TABLES` come from the generated schema** instead of hand-kept lists, so they list what DataMart publishes: `BOUNDARY` and `TREE_REGIONAL_BIOMASS` are gone, and `TREE_GRM_THRESHOLD`, `PROJECT`, the `*_REGEN`, `FVS_*` and `SUBP_SOIL_SAMPLE_*` tables and `LICHEN_SPECIES_SUMMARY` are added. A download warns when the database's FIADB release differs from the schema's, the cue to rerun `scripts/gen_fiadb_schema.py`.

### Fixed
- **`download()` failed for every state** (#178). It required `REF_STATE`, which `FIADB_REFERENCE.zip` doesn't contain, so each new database was discarded as incomplete. The required tables are now the reference tables pyFIA reads.
- **`condition_intervals()` and `tree_intervals()` returned database-dependent dtypes** (#179). They passed the stored types through, so on databases typed by guessing, 36 of their columns were text in some states and numbers in others (e.g. `t1_BALIVE`, `t1_HARVEST_TYPE3_SRS`, `t1_HT`). The builders now read every table with FIADB's types (`pyfia.core.fiadb_types.cast_to_fiadb_types`), and `condition_stand_metrics()` does the same.

## [1.5.0] - 2026-09-26

Unit-level building blocks for modelling change on FIA plots: stand
attributes per acre of condition, condition pairs and tree fates across two
measurements, reference and code lookups, and provenance. Each builder is
tested against an oracle that runs in CI. This release also fixes all-live
GRM estimates (#167) and `growth()` domains (#171), and removes the APIs
deprecated in 1.4.4.

### Added
- **`condition_stand_metrics()`** (#165): basal area, trees, QMD, aboveground biomass, net cubic and sawlog volume, and softwood basal-area share per acre of *condition*, one row per forest condition. Each tree's `TPA_UNADJ` is divided by its footprint's share of the condition (microplot, subplot or macroplot); basal area reproduces `COND.BALIVE` for every forest condition measured since 2015 in Alabama and Oregon. No EVALID needed; `plot_cns=` computes any set of plots.
- **`condition_intervals()`** (#164): one row per (time-1 condition, time-2 condition) pair on remeasured plots, for every time-1 condition in the at-risk land class, paired through `SUBP_COND_CHNG_MTRX` with a same-CONDID fallback (`LINK_METHOD`). Carries `CHNG_AREA_SHARE`, `t2_OUTCOME` and condition attributes at both times. Expanded, it reproduces `area_change()`.
- **`tree_intervals()`** (#170): one row per tree with a GRM record, with its component and `FATE`, `TPAGROW_UNADJ`, `TPAREMV_UNADJ`, `TPAMORT_UNADJ`, `SUBPTYP_GRM`, diameters and growth over the interval, midpoint volumes and biomass, and TREE attributes at both times. Expanded, it reproduces `removals()` and `mortality()`.
- **`pyfia.reference`** (#166): `forest_types()`, `forest_type_groups()`, `species()`, `species_groups()`, `owner_groups()`, `survey_units()`, `counties()` and `states()` read the database's REF tables, and **`join_reference()`** attaches their labels to any frame, raising `UnknownCodeError` on a code the table doesn't define.
- **`pyfia.constants.codes`** and **`label_codes()`** (#168): FIADB User Guide code tables (COND_STATUS_CD, RESERVCD, OWNCD, SITECLCD, STDORGCD, DSTRBCD, TRTCD, HARVEST_TYPE_SRS, STATUSCD, TREECLCD, AGENTCD, GRM components), each tested against the vendored guide.
- **`FIA.provenance()`** (#174): pyFIA version, the database's FIADB release, the clipped EVALIDs and states, and the database's path, size and modification time, with its SHA-256 on request. The three builders carry an `EVALID` column when the database is clipped to one evaluation.
- A **Remeasurement data** guide in the docs.

### Fixed
- **All-live GRM estimates left out microplot saplings** (#167). `growth()`, `mortality()`, `removals()` and `panel(level="tree")` with `tree_type="al"` (or `"live"`) read the `SUBP_*_AL` columns of `TREE_GRM_COMPONENT`, which cover trees at least 5 inches. EVALIDator's all-live estimates (trees at least 1 inch) use the `MICR_*_AL` columns, which pyFIA now uses. On Georgia EVALID 132303, all-live growth of aboveground biomass is 51,062,479.6 dry tons/yr (was 48,663,206.6), equal to EVALIDator snum 311 with its SE; all-live removals are 385.2 million trees/yr (was 129.6 million). **All-live GRM totals increase**; growing-stock and sawtimber totals are unchanged. Selecting EVALIDator's all-live trees at least 5 inches is tracked in #173.
- **`growth()` ignored `tree_domain`** (#171) unless the expression contained the literal text `DIA_MIDPT >= 5.0`. It now applies any expression as `removals()` and `mortality()` do: `DIA`, `SPCD` and `STATUSCD` are the GRM midpoint values, other TREE columns come from the tree's time-2 record, and an unknown column raises `InvalidDomainError`. On Georgia EVALID 132303, growing-stock growth with `tree_domain="SPCD == 131"` is 1,060,265,693.5 cu ft/yr, equal to EVALIDator's loblolly pine row (snum 202) with its SE. Undomained growth is unchanged.

### Removed
- `LandStatus.DENIED_ACCESS`, `LandStatus.HAZARDOUS`, `LandStatus.INACCESSIBLE` and `TreeComponent.HARVEST`, deprecated in 1.4.4 (#163). Use `LandStatus.NONSAMPLED` with `COND_NONSAMPLE_REASN_CD`, and the `TreeComponent.CUT` prefix.
- `pyfia.filtering.assign_forest_type_group`; use `add_forest_type_group` (#163).
- `pyfia.utils.reference_tables` and `join_forest_type_names()`, `join_species_names()`, `join_state_names()` and `join_multiple_references()` (#166). Use `join_reference(df, db, "forest_type" | "species" | "state" | ...)`.

### Tests
- Fixture tests that run in CI pin each builder to its oracle: `COND.BALIVE` for stand metrics, `area_change()` for condition pairs, `removals()`/`mortality()` plus tree accounting and annualisation for tree fates, and the REF tables and User Guide code tables for the lookups.
- EVALIDator validation tests cover all-live growth, mortality and removals, and growth by species.

## [1.4.5] - 2026-09-26

Correctness fixes for `area_change()` (#147, #148, #151, #157) and for
standard errors (#149, #159, null groups). `area_change()` totals now match
EVALIDator and are about half their 1.4.4 values; every other estimator's
totals and point estimates are unchanged.

### Fixed
- **`area_change()` counted every transition about twice** (#151). `SUBP_COND_CHNG_MTRX` repeats each subplot's proportions for the microplot (and, in macroplot states, the macroplot), and all rows were summed before dividing by 4. Each transition now counts once, on the footprint the condition's area is based on (`SUBPTYP` 1 for `PROP_BASIS` `SUBP`, 3 for `MACR`), with the matching adjustment factor. Conditions nonsampled at either measurement are left out, and with `annual=False` plots without `REMPER` count. These are EVALIDator's rules: on Georgia EVALID 132303, `gross_gain + gross_loss` over the period is 883,670.4 ac, equal to EVALIDator snum 128 − 127 (it was 1,766,173.2). **Every `area_change()` total is about half its 1.4.4 value.**
- **`area_change()` standard errors were inflated by the plot expansion factor** (#147). The variance now uses unexpanded plot values over every plot in the evaluation with Bechtold & Patterson's exact formula. Alabama EVALID 12403 net change: −17,368.5 ± 8,027.7 ac/yr (was −30,698.8 ± 98,206,025). On the same plot values this path reproduces EVALIDator's sampling errors for snum 127 and 128 exactly.
- **`area_change()` ignored `area_domain`** (#148). The domain now filters the current (time-2) condition, as in `panel()` and the GRM estimators. FIADB records some attributes only on forest conditions (`FORTYPCD` everywhere; `OWNGRPCD` and `RESERVCD` in many states), so a domain on one of them leaves out losses to nonforest land.
- **`area_change(land_type="timber")` reported forest land change** (#157). Timberland (forest land with `SITECLCD` 1–6 and `RESERVCD` 0) is now judged at each measurement. Georgia 132303: 895,215.0 ac over the period, equal to EVALIDator snum 130 − 129.
- **Grouped estimates dropped the SE of a null group** (#155). A null grouping value is a real group (for example, `OWNGRPCD` on nonforest land), but the variance was joined back on group keys, which never match nulls. Affected `area()`, `tpa()`, `volume()`, `biomass()`, `site_index()`, `carbon_pool()` and the grouped-variance helpers; `volume()`'s `N_PLOTS` for a null group was null too. `carbon_flux()` grouped by a column with a null group now includes that group's mortality and removals, which the same join had dropped.
- **`site_index()` standard errors left out plots without site index in the group** (#159). The grouped and `area_domain` paths used different plot subsets and the simplified formula, so both were too small (by up to 17% for small groups on Alabama EVALID 12401) and disagreed with each other. The SE is now the exact Bechtold & Patterson ratio-of-means variance over every plot in the evaluation. `SI_MEAN`, `N_PLOTS` and `N_CONDITIONS` are unchanged.
- **The grouped exact Bechtold & Patterson variance divided s²_h by n_h** (#149), making SEs about √n_h too small. No estimator reached this path in 1.4.4.
- The `site_index()` docstring listed an `SI_VARIANCE` column that it never returns.

### Tests
- `tests/unit/test_area_change_fixture.py` and `tests/unit/test_site_index_fixture.py` check `area_change()` and `site_index()` on the committed Alabama fixture against EVALIDator's SQL and independent Bechtold & Patterson computations. `tests/unit/test_null_group_se.py` covers null groups in every grouped estimator.
- The EVALIDator validation tests assert `area_change()` gain + loss against snum 127/128 and 129/130 (they printed the ratio before).

## [1.4.4] - 2026-09-26

Correctness fixes for GRM grouping, `panel()`, forest type groups and three
code constants (#135–#138). Totals from the EVALIDator-validated estimators
are unchanged; grouped GRM results and some labels change, as described below.

### Fixed
- **`mortality()` and `removals()` grouped or filtered trees by another condition's attributes** (#138). Condition data was collapsed to one row per plot with `first()` and joined to trees on `PLT_CN`, so `grp_by` or `area_domain` on any COND column (`DSTRBCD1–3`, `TRTCD1–3`, `OWNGRPCD`, `FORTYPCD`, `SITECLCD`, …) gave trees on multi-condition plots whichever condition came first. Each tree now gets the condition of its time-2 TREE record, which is how EVALIDator groups GRM estimates. On Georgia EVALID 132403, grouped totals by disturbance (mortality) and by treatment (removals) now match EVALIDator exactly, where they were off by 57.6M and 195.0M cu ft in total. Ungrouped totals, per-acre values and SEs are unchanged. `growth()` already used each tree's condition.
- **Grouped GRM standard errors were null for a null group** (#138). A null group is legitimate after the fix above: for example, trees diverted to a nonforest condition have no treatment or disturbance code. Its SE now matches EVALIDator's "Not available" group.
- **`panel()` ignored `area_domain` and `tree_domain`** (#136). Both were passed into the wrong parameter. `area_domain` now filters on the time-2 condition, like `land_type`; `tree_domain` filters on the GRM tree record, with `DIA` as the midpoint diameter, as in `removals()`. Columns a domain references are loaded if needed, including TREE-only columns such as `TREECLCD`.
- **`get_forest_type_group()` and related functions disagreed with FIADB for 102 of 207 forest types** (#135). Groups came from hardcoded code ranges; every code from 100 to 199 was "White/Red/Jack Pine", including loblolly/shortleaf and longleaf/slash pine. Groups now come from `REF_FOREST_TYPE.TYPGRPCD` via the generated `pyfia.constants.forest_types`. Estimator outputs with `FORTYPCD` pick up the corrected `FOREST_TYPE_GROUP` automatically.
- **`LandStatus`, `TreeComponent` and "Southern Pines" didn't match FIADB** (#137). `COND_STATUS_CD` 5 is "Nonsampled, possibility of forest land" and 6–7 don't exist. No GRM component is named `HARVEST`. "Southern Pines" included singleleaf pinyon (133) and left out shortleaf, slash and longleaf pine.

### Changed
- **Forest type group names are FIADB's, verbatim** (#135): for example "Loblolly / shortleaf pine group" instead of "White/Red/Jack Pine", and "Oak / hickory group" instead of "Oak/Hickory". A code missing from `REF_FOREST_TYPE` gets "Unknown" (or a null group code) with a warning listing the codes; no current state FIADB has such a code.
- **`assign_species_group(grouping_system="major_species")`**: "Southern Pines" is `REF_SPECIES.E_SPGRPCD` 1 and 2 (shortleaf, slash, longleaf, loblolly). Virginia pine (132) and singleleaf pinyon (133) are now "Pines" (#137).
- **`connectorx` is no longer a dependency.** No module used it, and it has no Python 3.14 wheels.

### Added
- **`panel(level="tree")` weights** (#136): `TPAGROW_UNADJ` (the interval weight for every GRM component, so survivor, mortality and ingrowth rows now carry one), `TPAREMV_UNADJ` and `TPAMORT_UNADJ` (annual rates, equal to `TPAGROW_UNADJ / REMPER` on their own rows). `TPA_UNADJ` keeps its meaning, the removals rate.
- **`panel(level="condition")` time-1 columns** (#136): `t1_CONDPROP_UNADJ` and a `t1_` copy of every `columns=` entry. The unprefixed names keep the time-2 values.
- `LandStatus.NONSAMPLED`; the exact `TreeComponent` values (`CUT1`, `MORTALITY2`, `NOT_USED`, …) plus `CUT`/`DIVERSION`/`REVERSION` prefixes; `pyfia.constants.species` (#137).
- Python 3.14 support, tested in CI.

### Deprecated
- `LandStatus.DENIED_ACCESS`, `LandStatus.HAZARDOUS`, `LandStatus.INACCESSIBLE` and `TreeComponent.HARVEST` warn on access and will be removed in 1.5.0 (#137).

### Tests
- A three-county Alabama FIADB subset is committed under `tests/fixtures/fiadb_al/` (CC BY 4.0, FIADB 1.9.4.00), so tests that need real FIA rows run in CI. The regression tests for #135–#138 and the existing `panel()` tests use it.
- New EVALIDator validation tests compare GRM totals and SEs grouped by a condition attribute.

## [1.4.3] - 2026-07-13

Bug-fix release for `most_recent` evaluation selection (#130). The release
also shipped the `pyfia.carbon` tree estimators merged after 1.4.2 (#122).

### Fixed
- **`clip_by_state(most_recent=True)` / `find_evalid(most_recent=True)` could select an old periodic evaluation instead of the current annual one** (#130) — the most-recent sort ordered by `END_INVYR` descending, but polars' default `nulls_last=False` sorts `NULL` first under `descending=True`. Periodic evaluations (which predate `END_INVYR` and store it as `NULL`) therefore outranked dated annual evaluations. For example, `FIA("CA.duckdb").clip_by_state(6, most_recent=True, eval_type="VOL")` selected the 1994 periodic EVALID `69401` instead of the 2021 annual EVALID `62101`, silently returning 1994-vintage plots. The sort now passes `nulls_last=True` so periodic evaluations sink to the bottom whenever a dated annual evaluation is available, in both the general and Texas East/West branches.

### NSVB-recompute tree carbon (`pyfia.carbon`, #122)

Restores the NSVB-recomputation tree-carbon path (#121) — deleted when the
broader carbon subsystem was deferred — so downstream NSVB-vs-FIADB
reconciliation work can resume. Only the two
tree estimators and their NSVB machinery are restored; the condition-level
pools remain deferred pending NULL-handling verification (#90).

#### Added
- **`pyfia.carbon` subpackage** — NSVB equation library, coefficient loaders, and carbon fractions (Models 1/2/4/5; S1a–S8b coefficient tables; Bailey DIVISION → species-level → Jenkins lookup precedence; S10a/S10b carbon fractions; vendored coefficient CSVs from GTR-WO-104 Supp1).
- **`live_tree()`** — NSVB live-tree carbon, recomputed tree-by-tree (AG from the NSVB biomass pipeline × species-specific S10a carbon fractions; BG bridged to FIADB `TREE.CARBON_BG`). Returns `CARBON_ACRE`, `CARBON_TOTAL`, `N_PLOTS`, `N_TREES`, and `CARBON_ACRE_SE`/`CARBON_TOTAL_SE`. Validated vs FIADB `CARBON_AG` on Georgia EVALID 132401 (130,806 trees): median per-tree error 0.085%.
- **`standing_dead()`** — NSVB standing-dead carbon (`STANDING_DEAD_CD=1`) with `REF_TREE_DECAY_PROP` decay reductions, Appendix K broken-top corrections (Table S11 crown ratios), and S10b dead carbon fractions.
- **Woodland-species coverage** — woodland species (`REF_SPECIES.WOODLAND='Y'`), which NSVB does not model, route to FIADB-stored `CARBON_AG` instead of collapsing to zero; a non-woodland SPCD matching neither an NSVB species-level row nor a Jenkins 1–9 group raises rather than silently zeroing.
- **NSVB validation gates** — per-tree parity tests against FIADB `CARBON_AG` on real Georgia inventory data.

#### Deferred
- Condition-level carbon pools (`understory`, `downed_dead`, `litter`, `soil_organic`), `total_ecosystem`, and `stock_change` remain held pending domain verification of their NULL handling (#90) — tracked separately.
- Native NSVB belowground coarse-root model (currently bridged to FIADB `TREE.CARBON_BG`).

## [1.4.2] - 2026-06-30

Bug-fix release closing four estimator issues found in the v1.4.1 public-docs
audit and the follow-up review (#109, #110, #111, #116). Point estimates and
standard errors are unchanged for every previously-working query; the changes
concern input validation, spatial grouping, and the opt-in variance columns.

### Fixed
- **`biomass(component="ROOT")` crashed with a `BinderException`** (#110) — `"root"` passed validation but then selected a non-existent `DRYBIO_ROOT` column. `"root"` has been removed from the valid component set; use `"bg"` for belowground/coarse-root biomass (`DRYBIO_BG`). Valid components are `AG`, `BG`, `TOTAL`, `BOLE`, `BRANCH`, `FOLIAGE` (case-insensitive).
- **`area(grp_by=<intersect_polygons attribute>)` crashed with a `BinderException`** (#116) — a spatial attribute (e.g. `REGION`) added by `intersect_polygons()` was routed into the `COND` query, where it does not exist. `area()` no longer requests polygon attributes from `COND` (they are supplied by the plot/stratification join), so spatial grouping works.
- **GRM estimators rejected the `tree_type` values they actually support** (#111) — `growth()`/`mortality()`/`removals()` advertise and internally handle `gs`/`al`/`sl`/`live`/`sawtimber`, but the shared validator only allowed `{all, dead, gs, live}`, so following the documented API raised `ValueError`. These estimators now validate against `{gs, al, sl, live, sawtimber}` (`al`/`live` → all-live, `sl`/`sawtimber` → sawtimber-size). `area()`/`volume()`/`biomass()`/`tpa()` keep `{all, dead, gs, live}`.
- **`variance=True` did not add variance columns (and broke `tpa()`)** (#109) — the flag was a no-op for most estimators, and for `tpa()` it dropped the standard-error columns entirely. Standard errors (`*_SE`) are now always returned, and `variance=True` adds matching `*_VARIANCE` columns (equal to the standard error squared) uniformly across every estimator.

### Changed
- **The standard-error / variance output contract is now uniform and opt-in.** `area()` and `volume()` no longer emit variance columns by default — pass `variance=True`. Variance columns use the standard-error-mirrored name (e.g. `VOLCFNET_TOTAL_SE` → `VOLCFNET_TOTAL_VARIANCE`, `AREA_SE_PERCENT` → `AREA_VARIANCE_PERCENT`); `tpa()`'s previous `*_VAR` columns are renamed to `*_VARIANCE`. `area_change()` now follows the same contract: it always returns `AREA_CHANGE_SE` and adds `AREA_CHANGE_VARIANCE` only with `variance=True` (replacing the previous `se_total`/`variance_total` columns).
- **GRM estimators no longer silently accept `tree_type="all"`/`"dead"`** (part of #111) — these previously fell through to growing stock; they now raise a clear `ValueError`.
- **`mortality(tree_type="sawtimber")` now matches `tree_type="sl"` exactly** — a redundant diameter/`VOLCSNET` filter was removed; the GRM `SL` population columns already encode sawtimber, so the two aliases are guaranteed identical.

## [1.4.1] - 2026-06-30

Bug-fix release for the Growth-Removal-Mortality (GRM) / condition-column paths,
reported while building disturbance × treatment-stratified carbon stock-change
against per-state FIADB DuckDBs. All public APIs from 1.4.0 remain backward
compatible; no estimation math, variance formulas, or EVALIDator-validated
numbers change for previously-working queries.

### Fixed
- **`clip_most_recent(eval_type="GRM")` always raised `NoEVALIDError`** (#102) — `find_evalid()` built a non-existent `EXPGRM` evaluation type. `eval_type` is now resolved through an explicit token → `EVAL_TYP` map: `"GRM"` is a working alias for the shared growth/removal/mortality family EVALID, raw `EXP*` codes pass through, and unknown tokens raise a clear error listing the valid options.
- **`area_domain` could not filter on COND columns that `grp_by` accepts** (#103) — e.g. `area_domain="DSTRBCD1 > 0"` raised `ColumnNotFoundError` for `growth()`/`mortality()`/`removals()`. Columns referenced in `grp_by`, `area_domain`, and `tree_domain` are now resolved against the real table schemas and threaded into the COND/TREE/PLOT loads uniformly across all four estimators.
- **`mortality()` / `removals()` crashed on `grp_by` columns outside a fixed allowlist** (#104) — e.g. `TRTCD1` was dropped before the variance step (a `ColumnNotFoundError`) where `growth()`/`biomass()` succeeded. `aggregate_cond_to_plot()` now carries every loaded condition column to plot level, so any grouping column survives.
- **`biomass(grp_by=...)` crashed on states where a grouping key is null for every group** (#105) — e.g. `DSTRBCD1` on Oregon raised a polars `SchemaError` (`i64` vs `null`) when the per-group variance frame inferred a `Null` dtype. Variance join keys are now dtype-aligned before joining; no joined value changes.
- **GRM estimators crashed on state databases that store numeric columns as `VARCHAR`** (#106) — e.g. `growth()` on AZ/NM/WY (`division with 'String'`) and `removals()` on MT/NV (`cannot compare string with numeric`). GRM arithmetic columns (`SUBP_TPA*_UNADJ_*`, `REMPER`, `DIA*`, `DRYBIO_*`, `MACRO_BREAKPOINT_DIA`, …) are cast to their declared numeric types at load.

## [1.4.0] - 2026-06-26

Adds the `tree_metrics()` estimator and a public `query()` method, plus EVALID,
variance, and downloader fixes and release hardening. All public APIs from
1.3.0 remain backward compatible.

### Added
- **`tree_metrics()` estimator** — TPA-weighted descriptive statistics for derived per-condition tree metrics (#73).
- **Public `query()` method** on `FIA` for raw SQL execution (#72).
- **PLT_CN / CONDID grouping** — support plot- and condition-level grouping columns for plot-condition estimates (#71).

### Changed
- **`__version__` is now read from package metadata** via `importlib.metadata` (#92) — `pyproject.toml` is the single source of truth, so the version string can no longer drift from the published package.

### Fixed
- **EVALID year parsing for single-digit state FIPS codes** (#78, #79, #80) — `_extract_evaluation_year()` now uses `END_INVYR` from `POP_EVAL` with an EVALID tiebreaker.
- **EVALID filtering not applied to all PLT_CN tables** (#76, #77) — tables such as `TREE_GRM_COMPONENT` were not filtered by EVALID; column-detection filtering now applies to direct and spatial filter paths.
- **Area variance underestimation for rare categories** when using `grp_by` (#68).
- **`sanitize_sql_path()` failure on Windows** when calling `download()` (#74).
- **Non-atomic file writes** in the downloader (#88) — downloads now write to a temporary file and atomically replace the destination (with cleanup on interrupt), and cache metadata is written the same way; an interrupted download/write no longer leaves a truncated file. `get_cached()` now verifies file size on every hit and supports opt-in MD5 verification (the stored checksum was previously never checked).
- **Silently cached broken databases on reference-table download failure** (#86) — `download()` now verifies the built database contains the required reference tables (`REF_SPECIES`, `REF_FOREST_TYPE`, `REF_STATE`) before caching. If any are missing/empty the incomplete database is discarded and a clear `DownloadError` is raised telling the user to retry, instead of caching a database that breaks `by_species` / name-join operations.

### Security
- **`clip_by_state()` / `clip_by_evalid()` now coerce arguments to `int`** (#87) — enforces the documented `int | list[int]` contract and rejects non-numeric input (e.g. `"37 OR 1=1"`) before it reaches the SQL `IN (...)` clause, closing a string-interpolation seam.

## [1.3.0] - 2026-02-07

### Added
- **Ratio-of-means variance for per-acre estimates** (#70).
- `Makefile` with test and validation convenience commands.
- Unit tests for previously untested estimators.

### Changed
- Modernized type annotations; explicit GRM error handling; stricter domain validation.

### Fixed
- All mypy type errors across 22 source files.
- Panel validation now sets the EVALID filter before calling `removals()`.
- Out-of-memory crash from conftest marker hooks; slow tests filtered by default.
- Miscellaneous technical-debt cleanup (#69).

## [1.2.1] – [1.2.3] - 2026-01-28 – 2026-01-29

Rapid maintenance releases. (Entries reconstructed from git history — these
versions predate git tagging, so per-patch attribution is approximate.)

### Added
- **`site_index()` estimator** — area-weighted mean site index.
- Jupyter tutorial notebooks for learning pyFIA.

### Changed
- Refactored variance calculation to eliminate duplication across estimators.
- Standardized EVALID handling across estimators.
- Consolidated input-validation logic into shared utilities.
- Removed fiatools branding/references.

### Fixed
- `growth()` now handles a missing `BEGINEND` table in DuckDB.
- Reference-table helper functions accept `Path` objects.
- Misleading ERROR log for missing tables (e.g. `BEGINEND`).
- Numerous notebook column-name, API, and Colab-compatibility fixes.

## [1.2.0] - 2026-01-18

### Added
- **`panel()` function** - Create t1/t2 remeasurement panels from FIA data:
  - Condition-level panels for harvest and area change analysis
  - Tree-level panels with GRM-based tree fate classification (survivor, mortality, cut, diversion, ingrowth)
  - Expansion factor support for per-acre estimates via `expand=True`
  - Configurable filters: `min_remper`, `max_remper`, `min_invyr`, `harvest_only`
- **`by_size_class` parameter for GRM estimators** - Group mortality, growth, and removals by diameter class:
  - `size_class_type="market"`: Pre-merchantable, Pulpwood, Chip-n-Saw, Sawtimber (species-aware)
  - `size_class_type="standard"`: FIA numeric ranges (1.0-4.9, 5.0-9.9, etc.)
  - `size_class_type="descriptive"`: Saplings, Small, Medium, Large
- **Pre-merchantable tree support** - Trees <5" DBH now supported in mortality estimation (fixes #67):
  - Use `tree_type="live"` to include all live trees
  - Properly categorized as "Pre-merchantable" in market size classes
  - TPA recommended for small trees (FIA doesn't calculate volume for <5" DBH)
- **AGENTCD grouping in mortality()** - Group mortality estimates by cause of death (tree-level)
- **DSTRBCD grouping in mortality()** - Group mortality estimates by disturbance code (condition-level)
- Example script `examples/mortality_by_cause.py` for timber casualty loss analysis

### Fixed
- **GRM totals ~60x too high when EVALID not set** - Trees were counted multiple times across all annual evaluations. Now auto-filters to most recent GRM evaluation with warning.
- **`area_domain` filter not applied in `area()` function** - Domain filters were being ignored
- **SQL injection vulnerabilities** - Fixed high-severity security issues in query construction
- **UNITCD not included when using AGENTCD grouping** - Missing grouping column in mortality output
- **Table caching bug** - Tables now reload when new columns are needed
- **Null rows in area estimation grouped output** - Fixed null rows appearing in results
- **COND table caching after other estimators** - Fixed stale cache issues

### Changed
- Refactored estimators to use centralized column resolution and data loading modules
- Improved error handling with custom exception hierarchy
- Enhanced type hints and validation across estimation module

## [1.1.0b1] - 2025-12-23

### Added
- **MotherDuck backend** - Cloud-based FIA data access via MotherDuck serverless warehouse
- **Spatial filtering** - New methods for geographic subsetting:
  - `clip_by_polygon()` - Filter plots to polygon boundary
  - `intersect_polygons()` - Join polygon attributes to plots for grouping
- **`area_change()` estimator** - Forest land transition analysis between inventory cycles
- `get_table_schema()` method for MotherDuckReaderWrapper
- `include_trees` parameter to `prepare_estimation_data()`
- Area change estimates to EVALIDator client
- Comprehensive spatial filtering guide

### Changed
- Optimized memory usage in biomass estimator with SQL-level filtering
- Optimized `area.py` apply_filters for cloud backends
- Standardized error handling with custom exception hierarchy
- Replaced magic numbers with EVALIDYearParsing constants

### Fixed
- MACRO_BREAKPOINT_DIA type comparison by casting to Float64
- Estimation import paths to use re-exported functions
- Spatial filters now properly flow polygon attributes through estimators

### Testing
- Added area_change validation tests against EVALIDator
- Added comprehensive unit tests for area_change estimator
- Added comprehensive unit tests for exceptions, parser, and constants

## [1.0.0b1] - 2025-12-16

### Added
- Complete estimation API with 8 core estimators:
  - `area()` - Forest land area estimation
  - `volume()` - Standing timber volume (net/gross/sound/sawlog)
  - `biomass()` - Above/below ground biomass
  - `tpa()` - Trees per acre and basal area
  - `mortality()` - Annual mortality volume
  - `growth()` - Annual net growth volume
  - `removals()` - Annual removals volume
  - `carbon_pools()` - Carbon stock by pool (AG/BG/total)
- EVALIDator validation framework with automated API testing
- Comprehensive variance estimation following Bechtold & Patterson (2005)
- FIA DataMart integration for direct data downloads
- Reference table utilities for species, forest types, and state names
- Filtering system for land types, tree types, and domain expressions
- Grouping capabilities for stratified analysis
- DuckDB backend with Polars LazyFrame for high performance

### Validated
- All core estimators validated against USFS EVALIDator API
- Point estimates match exactly (within floating point tolerance)
- Standard errors within acceptable tolerance:
  - Area estimates: 3%
  - Tree-based estimates (volume, biomass, tpa): 15%
  - GRM estimates (growth, mortality, removals): 30%

### Technical
- Implements stratified ratio-of-means variance formula (Eq. 4.1, 4.2, 4.8)
- Two-stage aggregation for proper stratum weighting
- Supports EVALID-based plot filtering for consistent estimation units

## [0.3.0] - 2025-12-15

### Added
- GRMBaseEstimator for growth/mortality/removals (Phase 2 estimates)
- Type hints across estimation module
- Property-based tests with Hypothesis
- Plot count tracking in validation tests
- SE validation with configurable tolerances

### Changed
- Replaced placeholder variance calculations with proper error handling
- Improved documentation with specific Bechtold & Patterson (2005) citations
- Enhanced validation test framework with plot count comparisons

### Fixed
- Variance calculations now properly handle ratio-of-means estimation
- GRM tests now correctly unpack 3 values from extract_grm_estimate

## [0.2.0] - 2025-XX-XX

### Added
- Initial estimation functionality
- Core database connectivity with DuckDB
- Basic filtering capabilities
- EVALIDator client for validation

## [0.1.0] - 2025-XX-XX

### Added
- Initial project structure
- FIA database abstraction layer
- Basic data reading capabilities

[Unreleased]: https://github.com/mihiarc/pyfia/compare/v1.10.0...HEAD
[1.10.0]: https://github.com/mihiarc/pyfia/compare/v1.9.0...v1.10.0
[1.9.0]: https://github.com/mihiarc/pyfia/compare/v1.8.0...v1.9.0
[1.8.0]: https://github.com/mihiarc/pyfia/compare/v1.7.0...v1.8.0
[1.7.0]: https://github.com/mihiarc/pyfia/compare/v1.6.0...v1.7.0
[1.6.0]: https://github.com/mihiarc/pyfia/compare/v1.5.0...v1.6.0
[1.5.0]: https://github.com/mihiarc/pyfia/compare/v1.4.5...v1.5.0
[1.4.5]: https://github.com/mihiarc/pyfia/compare/v1.4.4...v1.4.5
[1.4.4]: https://github.com/mihiarc/pyfia/compare/v1.4.3...v1.4.4
[1.4.3]: https://github.com/mihiarc/pyfia/compare/v1.4.2...v1.4.3
[1.4.2]: https://github.com/mihiarc/pyfia/compare/v1.4.1...v1.4.2
[1.4.1]: https://github.com/mihiarc/pyfia/compare/v1.4.0...v1.4.1
[1.4.0]: https://github.com/mihiarc/pyfia/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/mihiarc/pyfia/compare/v1.2.3...v1.3.0
[1.2.1]: https://github.com/mihiarc/pyfia/compare/v1.2.0...v1.2.3
[1.2.0]: https://github.com/mihiarc/pyfia/compare/v1.1.0b1...v1.2.0
[1.1.0b1]: https://github.com/mihiarc/pyfia/compare/v1.0.0b1...v1.1.0b1
[1.0.0b1]: https://github.com/mihiarc/pyfia/compare/v0.3.0...v1.0.0b1
[0.3.0]: https://github.com/mihiarc/pyfia/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/mihiarc/pyfia/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/mihiarc/pyfia/releases/tag/v0.1.0
