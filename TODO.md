# TODO

## Open items

- [ ] **Error density percentile is hardcoded to 0.**
  `calc_error_density_obj()` in `server_code/server_functions.py:992` returns a player's error density (errors per point) but always sets `percentile: 0` instead of a real ranking (see line 1081).
  Elsewhere (e.g. `reports_player.py`), percentiles are computed by comparing a player's stat to the league/tournament mean and stdev via the `calculate_percentile()` helper in `server_functions.py:2522`. This function never got wired up to do the same — it needs a league/tournament mean & stdev for error density, then a call to that helper (or equivalent) to replace the placeholder.

- [ ] **`pass_ea` (and possibly other `*_ea` metrics) producing extreme values.**
  Noted in `server_code/generate_player_metrics_json_server.py:330`. Needs investigation into why the pass expected-value metric (and related `*_ea` metrics) can come out as outliers/extreme values.

- [ ] **General cosmetic improvements to the UI.**
  Tighten up spacing/layout across the app, and check formatting/responsiveness on iPhone (mobile widths).

- [ ] **`master_player` data table — add full CRUD UI.**
  The `master_player` table (`app_tables.master_player`) is currently only read from and written to programmatically (e.g. `client_code/Homepage/DataMgr/btd_import/__init__.py`, `server_code/import_csv_file.py`). There's no form for a user to add, rename, or delete a player record directly — build one.

- [ ] **`ai_export_manager` — build a management UI.**
  `server_code/ai_export_manager.py` has no client-facing form. Add a UI to add, modify, and delete its records.

- [ ] **`rpt_manager` — build a management UI.**
  `server_code/rpt_manager.py` has no client-facing form. Add a UI to add, modify, and delete its records.

- [ ] **Stress test report generation.**
  Exercise the report-generation paths under load/volume to check performance and stability.

- [ ] **Expand help/FAQ content.**
  `client_code/Homepage/HelpPage/__init__.py` currently only has two hardcoded topic links (`video_upload_help`, `running_report_help`) — needs a proper FAQ/help section with more topics.
  Open design question: some help content is specific to this app, while other content is general enough to be shared across the AI app, this app, and the www app. Need to decide how that shared content is stored/managed so all three can access it without duplicating it (e.g. a shared content source vs. copy-pasted per app).

- [ ] **`rpt_mgr` table has a column named `Report Description` (invalid Python name).**
  `anvil validate anvil.yaml` reports `db_schema.rpt_mgr.columns[34].name: must be a valid Python identifier`. It sits next to a newer `report_description` column. The 1.0 code still falls back to the old column in `client_code/Homepage/ReportMgr/__init__.py:131` and `client_code/Homepage/ReportMgr/rpt_mgr_row_template/__init__.py:26`, so renaming or deleting it could break the Report Manager for older rows.
  Decided (Dec 2026): leave alone for now. Safe fix when ready: copy old values into `report_description` where empty, remove the two fallbacks, then delete the old column.
  Possible side effect: an invalid `anvil.yaml` may stop `anvil watch` from syncing edits. Not confirmed.

- [ ] **beach-cv changes needed for BI 2.0 (then re-copy `BI2_manifest_checks.py` and `Bi2_exchange_checks.py` into Anvil).**
  1. **Jersey numbers are text, not whole numbers.** In `tools/manifest.py` (`validate()` and wherever the manifest is built or read) treat `players.<slot>.jersey` as a string such as `"7"`, `"07"` or `"00"`. Keep the rule that the two players on a team can't share a jersey.
  2. Anywhere else beach-cv uses the jersey as an integer (for example matching against shirt numbers) needs to compare strings instead.
  3. Update the exchange format doc (`beach-cv-to-2.0-Exchange-Format.md`) so `match.players.<slot>.jersey` is a string. `validate_exchange.py` doesn't check `jersey` today.
  4. After beach-cv is updated, copy the new `manifest.py` rules into `BI2_manifest_checks.py` and `validate_exchange.py` into `Bi2_exchange_checks.py` (Anvil never edits these). Then change Anvil so the manifest stores `jersey` as text.
  Until then Anvil converts the jersey text to a whole number when it builds the manifest.
  Idea: the jersey number in the video is what each `jersey_a1/a2/b1/b2` column in `bi2_files` holds. It starts from `master_player.number` and the user can change it.

- [ ] **beach-cv: use the `match_uuid` that the Anvil manifest carries as the match's identifier (decided Dec 2026).**
  The manifest is the first step of every match, so Anvil makes the id there. Agreed contract:
  1. The manifest JSON gets a new top-level key `match_uuid`: a random UUID version 4, lower case with hyphens, e.g. `3ad930b1-152c-4be0-8058-998817c1588a`. Anvil makes it the first time a manifest is saved and never changes it for that manifest.
  2. beach-cv uses it as the export's `header.match_id` AND `match.match_id` (the same value in both), instead of making a new UUID. The importer check (`check_ids`) already requires a version 4 UUID.
  3. The manifest's `match_id` stays the short name; beach-cv keeps copying it to `match.source_match_id` and still uses it for file and folder names.
  4. Re-exporting the same manifest must give the same `match_id` again.
  5. A manifest with no `match_uuid` (older ones) still works: beach-cv makes a UUID as it does today. Anvil then adopts that id on the first import.
  6. beach-cv's manifest check should accept the key, and complain if it is present but not a version 4 UUID.
  After beach-cv is changed, tell Anvil, and copy the changed `manifest.py` rules / `validate_exchange.py` into `BI2_manifest_checks.py` / `Bi2_exchange_checks.py`.
  Anvil side (to do once the `match_uuid` column exists on `bi2_files`): make and keep the id, write it into the manifest, import by id first and by short name second, refuse when the ids differ.

- [ ] **When beach-cv uses the manifest's `match_uuid`: turn the strict check on.**
  In `server_code/bi2_admin_server.py` set `REFUSE_IF_MATCH_UUID_DIFFERS = True` (it is False during the transition, because beach-cv still makes its own id; see the comment above it). Then a file linked to a manifest by name whose `match_id` differs from the manifest's `match_uuid` is refused ("exported from a different manifest"). Add a test for the strict case through the import at the same time.
