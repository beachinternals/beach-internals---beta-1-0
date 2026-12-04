# BI 2.0: beach-cv JSON (v0.3) -> PPR2 mapping

Status: STEP 1 BUILT (server_code/bi2_ppr_conversion.py, first version 0.1). Built: points, touches, positions of all four players, outcome,
winner, score and sets. NOT built yet: zones, distances, speeds, angles, heights, tactic, pressure, momentum, weather, corrections
(the *_zone_*, *_dist, *_dur, *_speed, *_angle, *_height columns exist but are empty). Missing values are None (1.0 used 0 and 'empty'),
so the later 1.0 helper steps need a check before they are reused.
Goal: a new server module `bi2_ppr_conversion` reads `bi2_files.exchange_file` and writes `bi2_files.ppr2_data`
(a CSV, like `btd_files.ppr_data`). One match at a time, started by a button in the BI 2.0 admin.
The 1.0 code (`btd_ppr_conversion`) is never changed. Where its helper functions fit, PPR2 imports them.

## 0. Three things called "team" (read this first)

| Name | Where | Meaning | Example |
|---|---|---|---|
| `team` | `btd_files`, PPR, and (to add) `bi2_files` | OWNER: whose data this is (1.0: the uploading user's team) | `FAU`, `STETSON` |
| `teama`, `teamb`, `point_outcome_team` | PPR only | The PAIR on the court: the two player names joined by a space, alphabetical | `FSU 08 Julia FSU 11 Brooke` |
| `team_a`, `team_b` | `bi2_files` only | The SCHOOL each side comes from (the roster the players were picked from). Called "school" in the code | `FAU`, `STETSON` |
| `teams.A`, `teams.B` | the manifest JSON (sent to beach-cv) | The TEAM NAME of each side. Starts as the pair's first names, joined by a slash, and must be different for the two sides (inter-squad matches: both sides are the same school) | `Monika/Lucie` |

- PPR2 `team` (owner) is a new input on the manifest form and a new `team` column in `bi2_files`. It can't come from the logged-in user
  (admins are always INTERNALS).
- PPR2 `teama` / `teamb` are built from the player names (section 3), never from `team_a` / `team_b`.

## 1. Decisions made

- Column names stay as close to PPR as possible.
- Missing values are `None`, never 0 or "". The JSON has many nulls (ball position, landing, details). That is normal.
- A point ends at the **first terminal touch** (outcome ace, kill, error, blocked, point). Any touches after it are dropped.
  Example: serve = ace and pass = error -> the point is a serve ace. Attack = kill and dig = error -> a kill.
- Source of a touch = the ball x, y when present, else the touching player's x, y. A column says which one was used.
- Destination of a touch = the next touch's source. The last touch before the ball lands uses the `landing` position.
- `block` is not a dig. `free_ball` and `free_ball_received` are transition touches and are not recorded as digs.
- Low-confidence touches are converted anyway. The confidences are kept in columns (fixing weak touches is a beach-cv job).
- Positions of all four players at each touch are kept.
- Sets are found by counting points (as 1.0 does).
- Everything is matched by player_id, never by name.
- Who won a rally = who serves the NEXT rally (as 1.0). The terminal touch gives the point code and is used as a cross-check.
- Sets: 21, 21 and 15, win by 2.
- All the tracking data of all four players is kept at every touch, including vx and vy (they may show who is moving or guessing).
- `video_id` in PPR2 = the match's unique id from beach-cv (`match_id`), so "video_id + set" still identifies a set.

## 2. Coordinates

| | 1.0 BTD | beach-cv JSON | PPR (both) |
|---|---|---|---|
| x (across the net) | 0..1 | 0..8 m | 0..8 m |
| y (along the court) | 0..1 | 0..16 m, net at 8 | -8..+8 m, net at 0 |

- BTD is scaled by 8 and 16 (`ppr_transpose_x/y`). The JSON is already in metres, so there is **no scaling**: `y_ppr = y - 8`.
- Then the same rule as 1.0: every serve ends up from the near court (y = -8). When the serving team stands at the high-y end
  (y about 16), the court is rotated 180 degrees: `x -> 8 - x`, `y_ppr = 8 - y`. The decision is made per point from the serve's own position.
- Orientation of the final PPR system, as you described it: looking at the court from the near baseline, **x = 0 is the left, x = 8 the right**.
  The near court is quadrant 4 (x positive, y negative) and the far court is quadrant 1 (x and y positive).
- Assumption to verify: in the JSON, looking from the y = 0 end toward +y, x = 0 is also on the left. Then a serve from the low-y end
  needs no x flip, and a serve from the high-y end needs the 180 degree rotation. We check this on the first real conversion with a play you know.
- Velocities rotate with the court: when the rotation applies, `vx -> -vx` and `vy -> -vy` (`x_err` and `y_err` do not change).
- `near_court` is saved on each point, as in 1.0.
- Null positions stay null. They are never turned into 0.

## 3. Players

- The JSON slot (A1, A2, B1, B2) -> manifest `player_a1`... (player_id) -> `master_player` row.
- PPR player columns hold the 1.0 style name `TEAM NUMBER SHORTNAME`, built from `master_player` (stable across matches),
  e.g. `FSU 08 Julia`. NUMBER is the text in `master_player.number` (keeps a leading zero), NOT the jersey worn in the video.
- `teama` / `teamb` = the two player names joined by ONE SPACE, sorted alphabetically by that name text (as `resolve_match_players`),
  e.g. `FSU 08 Julia FSU 11 Brooke`. `point_outcome_team` uses exactly this string. It is not sorted by player_id.
- Existing reports rely on this: they find a team's rows with `teama.str.contains(team + ' ')`, and `deidentify_ppr` turns the names into
  `player_uuid` via `master_player` and rebuilds the label as `PLYR-x PLYR-y`. Using the same format keeps both working unchanged.
- (`dev_data/ppr4.tsv` shows an older style, `FAU21_FAU22`. The code is treated as current.)
- New columns carry the ids: `player_a1_id`, `player_a2_id`, `player_b1_id`, `player_b2_id`, and the jersey number worn in the video
  (`jersey_a1`...), which can differ from the master list.

## 4. Building the points

One PPR row per rally (a rally is explicit in the JSON). Within a rally, in action order:

| JSON action type | PPR use |
|---|---|
| serve | `serve_*` (starts the point) |
| receive | `pass_*` |
| set, before transition | `set_*` (the first one) |
| attack, before transition | `att_*` (the first one) |
| dig, before transition | the first-ball set if no set recorded yet (as 1.0) |
| dig, in transition | `dig_*` (first one only) |
| block | not a dig; ignored for the touch columns (kept for outcome only) |
| free_ball, free_ball_received | transition touches, not recorded |
| landing | gives the last destination and the fallback for the point winner |

"Transition" starts as in 1.0: the serving team touches the ball, or the 5th touch since the serve.
Touches after the terminal touch are dropped.

## 5. Point winner and outcome

**Winner of a rally = the team that serves the next rally** (as in 1.0, which does not trust the terminal labels). The server of the next rally
is the team on the next `serve` action. For the LAST rally of the match there is no next serve, so use the terminal touch, then the
`landing` (below), then the team in the lead (as 1.0's final point).

The **first touch (not the landing) with a terminal outcome** gives the point code and is checked against the winner:

| Terminal touch | Winner | point_outcome | point_outcome_team |
|---|---|---|---|
| serve ace | server | TSA | server's team |
| serve error | receiver | TSE | server's team |
| receive error (before any set) | server | TSE | receiving team |
| attack kill, first ball | attacker | FBK | attacker's team |
| attack error / blocked, first ball | other team | FBE | attacker's team |
| set error, first ball | other team | FBE | setter's team |
| kill / ace / block point, in transition | scorer | TK | scorer's team |
| error / blocked, in transition | other team | TE | the team that erred |

(`point_outcome_team` is the team that made the terminal touch, as in 1.0; the code says if that team scored or lost the point.)
`last_action_id` = the terminal touch's `action_id`. Touches after it are dropped.

- New column `point_winner` = the winning team's pair label. The score is built from the winner, not from the code.
- If the terminal touch points to a different winner than the next server, the score follows the next server, the point is flagged in the error
  text and `outcome_conflict` is set. These are the points to look at in the beach-cv review.
- No terminal touch at all: the winner is still known from the next server, and `point_outcome` is left empty (None).
- `landing` fallback (last rally only): `in` -> the team on the landing side loses; `out` or `net` -> the team that touched last loses.
  If everything is null, the team in the lead wins, as 1.0 does.

## 6. Score and sets

Same bookkeeping as 1.0 (`a_score`, `b_score`, `a_score_diff`, `a_set_diff`, `set`, `point_no`), but built from `point_winner`.
A set ends at 21 (sets 1 and 2) or 15 (set 3), won by 2 (the same rule as the manifest checks).
(1.0's `update_score` uses 21 for every set. That never mattered because nothing follows set 3. Only the momentum code knows set 3 is to 15.)
`final_set_scores` (when present) is used to check the counted result.

## 7. PPR columns: where each comes from

- **From the manifest / `bi2_files` row:** league, gender, year, comp_l1, comp_l2, comp_l3, game_date (date), venue_id (looked up from venue name),
  match_time (start_time), filename (the exchange file's name), team (the OWNER, see section 0).
- **From the JSON:** rally_id (rally), *_action_id (action_id), *_src_t (time_s), *_src_x/y (section 2), serve_player/pass_player/...
- **Calculated, same functions as 1.0** (imported, not copied, where they fit): *_dist, *_dur, *_speed, *_angle, zones, pass_oos,
  dig_quality, att_angular_zone. `*_height` in 1.0 comes from flight time; the JSON has ball height (z), so this can be improved later.
- **From the JSON detail:** pass_height (detail.pass_height.value), pass_touch_position (detail.pass_touch_posn.value),
  set_touch_type (detail.set_type.value). Other detail fields are mostly null for now.
- **Dropped:** `pass_rtg_btd` and the other quality ratings (not used).
- **Later stages (phase 2):** tactic, pressure score, momentum streak, weather, pass tracking, flags, corrections.
  They run on the PPR table, so many may be reusable as they are.

## 8. New PPR2 columns

For each touch T in serve, pass, set, att, dig:

- `T_src_from` ("ball" or "player"), `T_ball_z` (ball height at the touch, m)
- `T_player_conf` (verified, linked, ...), `T_conf_all`, `T_conf_touch`, `T_conf_type`, `T_conf_name`
- For each of the four players (a1, a2, b1, b2 = the PPR player order), ALL the tracking fields, transposed like the touch positions:
  `T_a1_x`, `T_a1_y`, `T_a1_x_err`, `T_a1_y_err`, `T_a1_vx`, `T_a1_vy`, `T_a1_v_conf`, `T_a1_id`, `T_a1_in_air`, `T_a1_detected`
  (10 fields x 4 players x 5 touches = 200 columns)

Plus: `player_*_id`, `jersey_*` (the number worn in the video), `point_winner`, `outcome_conflict`, `match_id`, `video_filename`,
`video_id` (= `match_id`, see below), `ppr2_version` (the converter version), `source_match_id`.

- **`video_id`:** 1.0 uses it to build a Balltime link for one play, and to find a unique match (video_id + set). In 2.0 it holds the match's
  unique id from beach-cv, so the second use works unchanged. The Balltime link builder (`build_point_video_link`) will not work for these
  rows; a 2.0 video link is a BI 3.0 question. Times are in video seconds, so a link can be built later once we know where videos live.
- Size: about 330 columns. If the league-level merge becomes slow or too big, the tracking columns can move to their own table later.
- Not in PPR2: the ball flight paths (`flights`) and the many empty `detail` fields (arm angles and so on). They stay in the stored JSON
  and can be added when they are filled in.

## 9. Pauses: timeouts, technicals, side switches, set breaks (added Dec 2026)

Four new PPR2 columns, filled by `find_pauses` in `bi2_ppr_conversion.py` (settings in `PAUSE_SETTINGS` at the top of that module):

| Column | Meaning |
|---|---|
| `pause_before_s` | seconds from the END of the previous rally to the SERVE of this one (number). Empty for the first rally, or if a time is missing |
| `pause_type` | `set_break`, `technical`, `timeout` or `side_switch`. Empty (None) for a normal rally |
| `pause_source` | only on a rally with a `pause_type`: `auto`, or `check` when a person should confirm it (a later step can set `reviewed`) |
| `timeout_called_by` | only for a `timeout`: the pair label of the team that won FEWER of the last 5 points before it (same set). Empty on a tie, or with fewer than 3 points |

- The pause is stored on the FIRST rally AFTER the break.
- A match with `final_set_scores` null (practice / inter-squad) is skipped: all four columns stay empty.
- Rules, in order, for each rally after the first: set changed = `set_break`; the technical (sets 1-2 only, at 21 combined points, looked for in a
  window of 20-22, the rally closest to 21 gets it, gap over the normal cutoff); a side-switch point (multiple of 7 in sets 1-2, 5 in set 3, not 0) =
  `timeout` if the gap is over the side-switch cutoff, else `side_switch`; otherwise `timeout` if the gap is over the normal cutoff.
- Cutoffs (seconds) by league (from `league_gender_year`; anything else uses NCAA): NCAA 65 / 75, FIVB 45 / 50.
- `check`: a set has more long breaks (technical + timeout) than allowed (3 in sets 1-2, 2 in set 3), or an earlier rally in the same set had an
  `outcome_conflict` or no winner (our counted score may be off).
- The Convert screen lists the pauses (set, rally, score before, type, gap).
