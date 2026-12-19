# ISSUES LOG

## `patient` table

### non-unique race and ethnicity values across encounters

In MIMIC-IV, patient race and ethnicity are documented at each encounter and the same patient can be documented with different race and ethnicity values across encounters. To ensure each patient has a unique value for `race_category` and `ethnicity_category` in CLIF's `patient` table, we consider values other than "unknown" or "other" to be informative, and choose the highest-frequency informative value for a patient across all encounters. When there is a tie, we choose the most recent. 

For example, if a patient's documented race, from least to most recent, is `asian, white, asian, white, other`, we would map this patient's race to `white`, because after excluding the uninformative `other`, `asian` and `white` are tied at a frequency of 2, but `white` is the most recent.

### Potential undercounting in race and ethnicity mapping

The race- and ethnicity-related fields in CLIF's `patient` table are sourced from MIMIC-IV's `race` field in the `admissions` table. MIMIC's `race` field provides a granular breakdown that merges what were historically documented separately as "race" and "ethnicity." Examples include "HISPANIC/LATINO - PUERTO RICAN", "SOUTH AMERICAN", "BLACK/CAPE VERDEAN", "WHITE - BRAZILIAN", and "ASIAN - ASIAN INDIAN".

Because patients no longer answer two separate questions, an Asian Hispanic patient would now be documented as "MULTIPLE RACE/ETHNICITY" instead of "Asian" for race and "Hispanic" for ethnicity. This could lead to undercounting of both categories in the final mapped result. If this patient chooses either category over the other, it would also lead to undercounting of the unchosen category.

In rarer cases, categories like "South American" which do not fit contemporary U.S. racial and ethnic classification schemas are mapped to uninformative "Other" or "Unknown" categories, since we cannot determine if the patient is of Spanish origin (which would classify them as "Hispanic").

Each of these edge cases accounts for approximately 0.1% of the patient population. See discussion: [https://github.com/MIT-LCP/mimic-code/issues/1236](https://github.com/MIT-LCP/mimic-code/issues/1236)

## `hospitalization` table

### `admission_type_category`

The current mapping to the `admission_type_category` field is known to have questionable congruence and is being actively investigated and subject to change.

## `labs` table

### `lab_order_dttm`

There are three date-time fields in CLIF's `labs` table: `lab_order_dttm`, `lab_collect_dttm`, `lab_result_dttm`. In MIMIC, only two date-time fields are available: `[charttime](https://mimic.mit.edu/docs/iv/modules/hosp/labevents/#charttime)` and `[storetime](https://mimic.mit.edu/docs/iv/modules/hosp/labevents/#charttime)`. `charttime` is said to capture "usually the time at which the specimen was acquired" and therefore mapped to `lab_collect_dttm`, while `storetime` is "when the information would have been available to care providers" and therefore mapped to `lab_result_dttm`. This leaves `lab_order_dttm` null which has caused issue in previous projects. Therefore, in the interest of not having an entirely null field, starting from the 1.0.0 release,`lab_order_dttm` is populated with the same `[charttime](https://mimic.mit.edu/docs/iv/modules/hosp/labevents/#charttime)` from MIMIC that was previously mapped to `lab_collect_dttm` only.

## `medication_admin_*` tables

### `med_route_category`

In MIMIC-IV, information about the route of medication administration is dispersed across multiple fields: `ordercategoryname`, `secondaryordercategoryname`, `ordercomponenttypedescription`, `ordercategorydescription`, `category`. In [most cases](https://docs.google.com/spreadsheets/d/1QhybvnlIuNFw0t94JPE6ei2Ei6UgzZAbGgwjwZCTtxE/edit?gid=2143004591#gid=2143004591), a combination of one or more of these fields are enough to determine the `med_route_category` in CLIF. In [rarer cases](https://docs.google.com/spreadsheets/d/1QhybvnlIuNFw0t94JPE6ei2Ei6UgzZAbGgwjwZCTtxE/edit?gid=1471893996#gid=1471893996) where these are not enough, we also take into account the particular medication. For example, for the same `ordercategoryname` = '11-Prophylaxis (Non IV)', we know 'Heparin Sodium (Prophylaxis)' would have to be administered intramuscularly (`med_route_category` = 'im'), while 'Pantoprazole (Protonix)' would have to be administered enterally (`med_route_category` = 'enteral'). The only 2 exceptions so far are 'Insulin - Humalog' (`itemid = 223262`) and 'Naloxone (Narcan)' (`itemid = 222021`) which are only marked to be `05-Med Bolus` and are currently mapped to `iv` but theorectically they can be administered through IM or inhalation in very rare cases.

## `patient_assessments` table

### Imputed vs. raw GCS scores

Two versions of GCS scores are provided. The MIMIC-imputed version is provided along with other scores in the `patient_assessments` table. Starting from v1.1.0, a raw version -- without any imputation or other form of processing -- is also provided, in the form of a `patient_assessments_raw_gcs` supplemental table that follows the same schema as the main `patient_assessments` table but contains only the raw GCS scores. 

The main `patient_assessments` table contains GCS scores derived from the [official MIMIC-IV GCS concept script](https://github.com/MIT-LCP/mimic-code/blob/main/mimic-iv/concepts/measurement/gcs.sql). This script is reused for reproducibility, so that users obtain the same GCS data as represented in the original MIMIC-IV derived concepts. The script applies the following before computing `gcs_total`:

- when a GCS component (motor, verbal, or eyes) is missing at a given charttime, the most recent value within the preceding 6 hours is carried forward
- when no prior value exists within the lookback window, each component defaults to its best possible score (motor=6, verbal=5, eyes=4)
- when the verbal response is recorded as "No Response-ETT" (intubated patient), the total GCS is set to 15

The `patient_assessments_raw_gcs` supplemental table contains GCS scores taken directly as charted in MIMIC-IV's `chartevents` table, without the above processing:

- each component value reflects exactly what was charted at that time, with no lookback or defaults applied
- when patients are intubated, their `gcs_verbal` is charted as "No Response-ETT" and is mapped to `numerical_value` of `NULL`, with the original text preserved in `categorical_value`. (This accounts for 36% of all `gcs_verbal` values.)
- since computing `gcs_total` would inevitably require imputing the missing `gcs_verbal` in the case of intubated patients, it is neither computed nor provided, so as to adhere to the intent of providing GCS scores as originally charted and to avoid obscuring the imputed nature of `gcs_total`. 

### `cam_loc`

One of the MIMIC-IV items currently mapped to CLIF's `cam_loc` field is shown to have poor consistency. For a detailed discussion, see [#17](https://github.com/Common-Longitudinal-ICU-data-Format/CLIF-MIMIC/issues/17).

## `hospital_diagnosis` table

### `diagnosis_primary`

The `diagnosis_primary` field is sourced from the `seq_num` field in MIMIC-IV's `diagnoses_icd` table. The same [caveat](https://mimic.mit.edu/docs/iv/modules/hosp/diagnoses_icd/#seq_num) in the MIMIC-IV documentation applies.

### `poa_present`

MIMIC-IV only contains un-dated billing diagnoses that do not indicate whether the diagnosis was present on admission or not. Thus, the `poa_present` field is all NULL. See [https://github.com/MIT-LCP/mimic-code/issues/954](https://github.com/MIT-LCP/mimic-code/issues/954) for more details.

### `diagnosis_code`

The ICD codes in MIMIC-IV follow the dotless format (i.e. 'N170' rather than 'N17.0'). This pattern is preserved in CLIF-MIMIC. 

## `patient_diagnosis` table

For the same reason as above, this table is not available.

## `mcs` table

> Renamed from `ecmo_mcs` and restructured to the CLIF 3.0.0 **long format** (one row per recorded setting/measurement) in the latest (unreleased) update.

- a `device_context` variable links parameters from the same physical device in MIMIC, so e.g. 'Flow (L/min) (HeartWare)' is not confused with 'Flow Rate (Impella)'. Sometimes MIMIC's item information is coarser than the CLIF `device_category` -- e.g. we cannot infer directly from 'Left Ventricular Assit Device Flow' whether it is a durable, temporary, or Impella LVAD -- so `device_context` links parameters and devices at the minimum. It lives in the mapping CSV (`data/mappings/mimic-to-clif-mappings - mcs.csv`). It is an internal grouping key, but is **preserved in the output as `_device_context`** (leading underscore = non-CLIF-standard) for users' own QA of device linkage.
- device identity (`support`/`device`/`config`) is driven by two mapping tables: `mcs_device.csv` translates a charted device value (Circuit Configuration, Device (VAD), Type of Catheter, Type (Tandem Heart)) into categories and carries a **value-aware `device_context`** that can re-route an event to the finest setting-side context it supports (e.g. Impella `RP` → `impella_r`); and `mcs_device_context.csv` supplies **per-context defaults** for settings-only devices with no device event (Centrimag, HeartWare, HM II). Identity attaches when a device event is charted at the exact same timestamp, else falls back to the per-context default. Carry-forward (as-of) attachment is a planned enhancement. Note the side-ambiguous device items are tagged with a **side-neutral `device_context` in `mcs.csv`** -- the Impella catheter item (229679) is `impella` and the Tandem item (228199) is `tandem_heart` -- so the *side* is assigned only from the charted value via `mcs_device.csv`, never assumed from the item.
- **biventricular support (BiVAD):** a patient can have concurrent left + right devices charted under one itemid at the same timestamp -- a left + right Impella (`2.5 / CP` + `RP`) or Tandem (`LA` + `RA`). Because Impella settings are side-split in MIMIC (`(R)` items), value-aware routing resolves them precisely (left → `lvad`, right → `rvad`). Tandem settings are **not** side-tagged, so concurrent `LA` + `RA` is genuinely ambiguous: the `*_category` fields are left **NULL** (uncertain, not guessed) except the unambiguous `device_category = tandemheart`, while the `*_name` fields **keep the full raw source** -- both device strings joined, e.g. `Type (Tandem Heart) = Left Ventricular Assist/LA | Type (Tandem Heart) = Right Ventricular Assist/RA` -- so the ambiguity is visible for QA. The general rule in `device_events` is conflict-safe for categories (all rows in a group agree → keep the value, disagree → NULL); `*_name` always retain all concurrent source strings.
- `UNSPECIFIED` is **not** a value that appears in the output. It is a placeholder used in the mapping files (`mcs_device.csv`, `mcs_device_context.csv`) to explicitly record "considered → no specific value applies", and is mapped to `NULL` when the table is built. Using the literal token rather than a blank cell disambiguates a *decided* null from a not-yet-mapped blank. (Separately, the mapping's `config_category = "5"` for the Impella 5.0 differs from the mCIDE `5_0` spelling -- passed through as-is pending mapping-owner review.)

