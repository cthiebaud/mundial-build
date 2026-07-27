"""
load.py — phase 1 of the two-phase DB build: load pipeline artifacts into
pipeline/mundial.db, the canonical relational model defined by
pipeline/schema.sql. The DB file is a rebuildable artifact (gitignored);
run this any time an input below changes, then pipeline/export.py.

Sits AFTER the existing pipeline scripts and reads their outputs as-is —
nothing upstream changes:

  pipeline/countries.json         (fetch_countries.py)
  pipeline/map_data.json          (build_json.py + add_wiki_urls.py)
  pipeline/player_wiki.json       (build_player_wiki.py)
  pipeline/wiki_<lang>.json x5    (add_wiki_urls.py)
  pipeline/r32_teams.json         (fetch_r32_teams.py)
  pipeline/discipline_stats.json  (fetch_discipline_stats.py)
  pipeline/geocode_cache.json     (geocode_birthplaces.py)
  data/elo_rank.json              (update_elo_rankings.py)
  data/fixtures.json              (fetch_fixtures.py)

All but data/elo_rank.json and data/fixtures.json are pipeline-internal
intermediates now, not frontend-facing — only this script reads them
(r32_teams.json's iso2 map moved to data/v2/live.json's "teams" key). They
live in pipeline/, committed (not gitignored), because add_wiki_urls.py/
build_player_wiki.py/fetch_r32_teams.py/fetch_discipline_stats.py hit live
external APIs to produce them and aren't cheap to regenerate on a whim,
same as wc2026_players.csv/wc2026_coaches.csv.

Team elimination status (the team_status table / data/v2/status.json) is
derived here from data/fixtures.json's round/status/winner fields — a pure
classification (see classify_round/compute_eliminated below), not a
separate api-football fetch.

pid stability: pipeline/person_registry.csv (committed) pins every person
ever seen to a pid, matched by api-football id first, then by
(nation iso2, name). New persons get fresh pids appended; a pid is never
reused, and rows for persons no longer in the data are kept as tombstones.

Fails loudly on anything unexpected. The one tolerated defect is the known
duplicate-wiki-title case (see UNIQUE(lang, title) in schema.sql): the
conflicting titles are skipped with a warning, so the affected person
ships without a wiki link until the source data is fixed upstream.

main() is a plain sequence of the insert_* steps below, in dependency
order; each one owns its own table(s) and its own loud failure.
"""
import csv
import json
import sqlite3
import sys
from pathlib import Path
from typing import NamedTuple, Optional

import country_registry as reg
from geocode_birthplaces import strip_admin_qualifier

PIPELINE = Path(__file__).parent
DATA     = PIPELINE.parent / "data"  # still-submodule output: elo_rank.json

DB_PATH       = PIPELINE / "mundial.db"
SCHEMA_PATH   = PIPELINE / "schema.sql"
REGISTRY_PATH = PIPELINE / "person_registry.csv"

LANGS = ["en", "fr", "de", "it", "es"]

# Actual tournament squad size when != 26 (injury withdrawals shrink the
# squad but the withdrawn player stays on Wikipedia's roster, so this is
# not derivable from person rows). Source of the frontend's SQUAD_SIZE
# override, which migrates here.
SQUAD_SIZE_OVERRIDES = {"at": 25, "ca": 25}

POP_SOURCE = "data.worldbank.org/indicator/SP.POP.TOTL"

FINISHED = {"FT", "AET", "PEN"}

# Knockout stage names as api-football actually returns them for this
# league/season (verified live — see fetch_r32_teams.py's find_r32_round
# for the naming-varies-by-edition caveat; add fallbacks here if a future
# re-run reports an unrecognized round name for a knockout fixture).
KNOCKOUT_STAGES = ["Round of 32", "Round of 16", "Quarter-finals", "Semi-finals",
                   "3rd Place Final", "Final"]

# iso2 -> country.id, the FK every insert below writes.
cid = reg.canonical_id


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def classify_round(round_name):
    """-> 'group' | one of KNOCKOUT_STAGES | None (unrecognized)."""
    if round_name.lower().startswith("group stage"):
        return "group"
    for stage in KNOCKOUT_STAGES:
        if stage.lower() == round_name.lower():
            return stage
    return None


# ── team_status: elimination classification ─────────────────────────────────

def check_unrecognized_rounds(fixtures):
    """An unrecognized round with a FINISHED fixture in it means real
    elimination data would be silently dropped — fail loudly instead. An
    unrecognized round with nothing decided yet is harmless forward-looking
    noise — warn only."""
    decided = [f for f in fixtures if f["status"] in FINISHED]
    if decided:
        names = sorted({f["round"] for f in decided})
        sys.exit(f"FATAL: {len(decided)} finished fixture(s) in unrecognized "
                 f"round(s) {names} — their eliminations would be silently dropped. Add the "
                 f"round name to KNOCKOUT_STAGES (or the group-stage prefix check) and re-run.")
    if fixtures:
        names = sorted({f["round"] for f in fixtures})
        print(f"  Warning: unrecognized round name(s) with nothing decided yet, ignored: "
              f"{names}", file=sys.stderr)


def group_stage_eliminations(group_fixtures, r32_fixtures):
    """-> {iso2: {"round", "date", "lostTo"}} for the teams that missed the
    Round of 32 cut — decided only once every group fixture is finished, by
    checking which WC2026 teams are absent from the Round of 32 field. That
    absence IS the tie-break result, already computed by whoever seeded that
    round. Empty while the group stage is still running, or while the Round
    of 32 field isn't known yet."""
    if not group_fixtures or not all(f["status"] in FINISHED for f in group_fixtures):
        return {}
    if not r32_fixtures:
        print("  Group stage finished but Round of 32 isn't scheduled/known "
              "yet — skipping group-stage elimination for now", file=sys.stderr)
        return {}
    r32_iso2 = {f[side] for f in r32_fixtures for side in ("home", "away") if f[side]}
    wc2026_iso2 = {reg.resolve_iso2(n) for n in reg.wc2026_nations()}
    return {iso2: {"round": "Group Stage", "date": None, "lostTo": None}
            for iso2 in sorted(wc2026_iso2 - r32_iso2)}


def knockout_eliminations(by_stage):
    """-> (eliminated, third_place): each finished knockout fixture's loser is
    eliminated at that round, dated to kickoff, with lostTo recording the
    winner. The 3rd Place Final goes to the second dict instead — see
    compute_eliminated's docstring for why the two are kept separate."""
    eliminated, third_place = {}, {}
    for stage in KNOCKOUT_STAGES:
        for f in by_stage.get(stage, []):
            if f["status"] not in FINISHED or f["winner"] is None:
                continue
            loser_side = "away" if f["winner"] == "home" else "home"
            loser, winner = f[loser_side], f[f["winner"]]
            if not loser:
                print(f"  Warning: could not resolve country for eliminated "
                      f"team in fixture {f['id']}", file=sys.stderr)
                continue
            date = f["date"][:10]
            if stage == "3rd Place Final":
                third_place[loser] = {"result": "lost", "date": date, "opponent": winner}
                third_place[winner] = {"result": "won", "date": date, "opponent": loser}
            else:
                eliminated[loser] = {"round": stage, "date": date, "lostTo": winner}
    return eliminated, third_place


def compute_eliminated(fixtures):
    """-> ({iso2: {"round", "date", "lostTo"}}, {iso2: {"result", "date", "opponent"}})
    from data/fixtures.json's fixture list. See fetch_team_status.py's former
    docstring (git history) for the elimination-logic rationale this ports
    verbatim — split across group_stage_eliminations/knockout_eliminations
    above, which document their half of it.

    Second dict covers ONLY the two Semi-finals losers who go on to play the
    3rd Place Final — keyed by iso2, `result` is 'won' or 'lost'. Kept fully
    separate from the first dict so the consolation match can never overwrite
    a team's real bracket-elimination round/lostTo: both Semi-finals losers
    already get an `eliminated` entry when that stage is processed, and the
    3rd Place Final used to be just another stage in the same loop, so
    whichever of the two lost it got its entry silently clobbered — round
    flipping from 'Semi-finals' to '3rd Place Final', lostTo flipping from
    its real Semi-finals conqueror to its 3rd-place opponent, destroying the
    win-backlink that's the only proof the other Semi-finals winner won that
    round.
    """
    by_stage = {}
    for f in fixtures:
        by_stage.setdefault(classify_round(f["round"]), []).append(f)

    check_unrecognized_rounds(by_stage.get(None, []))

    eliminated = group_stage_eliminations(by_stage.get("group", []),
                                          by_stage.get("Round of 32", []))
    knockout, third_place = knockout_eliminations(by_stage)
    eliminated.update(knockout)
    return eliminated, third_place


# ── team_discipline ────────────────────────────────────────────────────────

def zero_stage_totals():
    """-> a fresh zeroed per-(team, stage) discipline accumulator."""
    return {"matches": 0, "fouls_committed": 0, "fouls_suffered": 0,
            "yellow_cards": 0, "red_cards": 0}


def compute_discipline(fixtures, fixture_stats):
    """-> {iso2: {stage: {"matches", "fouls_committed", "fouls_suffered",
    "yellow_cards", "red_cards"}}}, crossing data/fixtures.json with
    fetch_discipline_stats.py's pipeline/discipline_stats.json (raw per-
    fixture, per-team counts). Stage bucketing reuses classify_round() — the
    same function compute_eliminated() uses — so a fixture's discipline
    stage can never disagree with its elimination round. A finished fixture
    missing from fixture_stats (discipline_stats.json not re-run since it
    finished) is skipped with a warning rather than failing the load:
    discipline stats are supplementary, unlike elimination status."""
    totals = {}
    missing = []
    for f in fixtures:
        if f["status"] not in FINISHED:
            continue
        stats = fixture_stats.get(str(f["id"]))
        if stats is None:
            missing.append(f["id"])
            continue
        stage = classify_round(f["round"])
        if stage is None:
            continue  # compute_eliminated() already fails loudly on this if it matters
        if stage == "group":
            stage = "Group Stage"
        for iso2, opp_iso2 in ((f["home"], f["away"]), (f["away"], f["home"])):
            if iso2 not in stats or opp_iso2 not in stats:
                continue
            t = totals.setdefault(iso2, {}).setdefault(stage, zero_stage_totals())
            t["matches"] += 1
            t["fouls_committed"] += stats[iso2]["foulsCommitted"]
            t["fouls_suffered"] += stats[opp_iso2]["foulsCommitted"]
            t["yellow_cards"] += stats[iso2]["yellowCards"]
            t["red_cards"] += stats[iso2]["redCards"]

    if missing:
        print(f"  Warning: {len(missing)} finished fixture(s) missing from "
              f"discipline_stats.json (re-run fetch_discipline_stats.py): "
              f"{sorted(missing)}", file=sys.stderr)
    return totals


# ── persons: collection, pid assignment, birth cities ──────────────────────

class Person(NamedTuple):
    """One player or coach as map_data carries them, before pid assignment.
    birth_lat/birth_lon/birth_population (from build_json.py, ultimately
    Wikidata's P19-target P625/P1082 — see wc2026_birthplaces.py's
    enrich_birth_coordinates) are None unless that coordinate was resolved
    and agreed with birthCity (birth_population may still be None even
    then — not every place entity has a P1082 statement)."""
    name: str
    role: str
    nation: str              # iso2 of the team they play for / coach
    birth: str               # iso2 of the birth country
    caps: int
    title: str               # EN Wikipedia title
    surname: str
    shirt_number: Optional[int]
    birth_city: Optional[str]
    position: Optional[str]
    birth_lat: Optional[float]
    birth_lon: Optional[float]
    birth_population: Optional[str]


def make_person(p, nation, birth):
    """-> Person from one map_data player/coach object."""
    return Person(name=p["name"], role=p.get("role", "player"),
                  nation=nation, birth=birth,
                  caps=p["caps"], title=p["wikiTitle"],
                  surname=p.get("surname") or p["name"],
                  shirt_number=p.get("shirtNumber"),
                  birth_city=p.get("birthCity"), position=p.get("position"),
                  birth_lat=p.get("birthLat"), birth_lon=p.get("birthLon"),
                  birth_population=p.get("birthPopulation"))


def collect_persons(map_data):
    """One Person per person, in map_data file order (this order feeds pid
    assignment for new persons, and export re-derives the file's sort
    orders stably from it). Exports are grouped under their birth country,
    natives under their nation (birth country == nation by definition)."""
    persons = []
    for rec in map_data["data"]:
        birth_iso2 = reg.resolve_iso2(rec["country"])
        for p in rec["players"]:
            persons.append(make_person(p, reg.resolve_iso2(p["nation"]), birth_iso2))
    for nation, players in map_data["natives"].items():
        iso2 = reg.resolve_iso2(nation)
        for p in players:
            persons.append(make_person(p, iso2, iso2))
    return persons


def load_registry():
    """-> (rows, af_to_pid, key_to_pid, next_pid). rows keyed by pid.
    af_to_pid is keyed by (role, af_id): api-football coach and player ids
    are separate id spaces that collide numerically (see schema.sql)."""
    rows, af_to_pid, key_to_pid = {}, {}, {}
    if REGISTRY_PATH.exists():
        with open(REGISTRY_PATH, encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                pid = int(r["pid"])
                af_ids = [int(a) for a in r["af_ids"].split(";") if a]
                rows[pid] = {"role": r["role"], "iso2": r["iso2"],
                             "name": r["name"], "af_ids": af_ids}
                key_to_pid[(r["iso2"], r["name"])] = pid
                for af in af_ids:
                    af_to_pid[(r["role"], af)] = pid
    next_pid = max(rows, default=-1) + 1
    return rows, af_to_pid, key_to_pid, next_pid


def write_registry(rows):
    with open(REGISTRY_PATH, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["pid", "role", "iso2", "name", "af_ids"])
        for pid in sorted(rows):
            r = rows[pid]
            w.writerow([pid, r["role"], r["iso2"], r["name"],
                        ";".join(str(a) for a in r["af_ids"])])


def assign_pids(persons, af_ids_of):
    """Match each person against the registry ((role, af id) first, then
    (iso2, name)), allocate fresh pids for new ones, rewrite the registry."""
    rows, af_to_pid, key_to_pid, next_pid = load_registry()
    pids, added = [], 0
    for p in persons:
        af_ids = af_ids_of.get((p.nation, p.title), [])
        pid = next((af_to_pid[(p.role, a)] for a in af_ids if (p.role, a) in af_to_pid), None)
        if pid is None:
            pid = key_to_pid.get((p.nation, p.name))
        if pid is None:
            pid, next_pid = next_pid, next_pid + 1
            added += 1
        # refresh the matched/new row (pid is the only immutable part)
        rows[pid] = {"role": p.role, "iso2": p.nation, "name": p.name,
                     "af_ids": sorted(set(rows.get(pid, {}).get("af_ids", []) + af_ids))}
        key_to_pid[(p.nation, p.name)] = pid
        for a in af_ids:
            af_to_pid[(p.role, a)] = pid
        pids.append(pid)

    if len(set(pids)) != len(pids):
        sys.exit("FATAL: two persons resolved to the same pid — registry is ambiguous")

    write_registry(rows)
    return pids, added


def index_af_ids(player_wiki):
    """-> {(nation iso2, wikiTitle): [api-football id, ...]}; one person can
    have several (api-football duplicate-id records, see schema.sql)."""
    af_ids_of = {}
    for iso2, entries in player_wiki.items():
        for af_id, info in entries.items():
            af_ids_of.setdefault((iso2, info["wikiTitle"]), []).append(int(af_id))
    return af_ids_of


def collect_wikidata_coords(persons):
    """-> {(canonical city name.lower(), birth iso2): (lat, lon, population)},
    from every person who already has a Wikidata-sourced coordinate — built
    BEFORE the person loop so order in `persons` doesn't matter. Consulted by
    anyone who'd otherwise fall through to Nominatim: without this, e.g.
    10 of 13 Amman-born players resolve directly via Wikidata (one shared
    point) while the remaining 3 hit Nominatim's OWN, independently
    resolved "Amman" point — same real city, ~1km apart, but two visibly
    distinct pins at city-level map zoom. Safe to keep only the first
    coordinate seen per key: wc2026_birthplaces.py's own sibling-adoption
    pass already guarantees every Wikidata-sourced person sharing a
    canonical name+country has the IDENTICAL coordinate by this point, so
    there's no ambiguity to arbitrate here."""
    coords = {}
    for p in persons:
        if p.birth_city and p.birth_lat is not None and p.birth_lon is not None:
            canonical = strip_admin_qualifier(p.birth_city) or p.birth_city
            coords.setdefault((canonical.strip().lower(), p.birth),
                              (p.birth_lat, p.birth_lon, p.birth_population))
    return coords


def resolve_city_row(p, geocode, wikidata_coords):
    """-> the city row (name, country, lat, lon, population, actual_name,
    source) for one person's scraped birth_city. lat/lon/population/source
    are all None when nothing resolved the place — the name is still kept,
    so a rerun doesn't have to re-resolve it (see schema.sql's city).

    actual_name is a pure string derivation of birth_city itself (see
    strip_admin_qualifier/FALLBACK_PATTERNS) — computed uniformly here
    regardless of which source resolves the coordinate below, not sourced
    from geocode_cache.json's own (Nominatim-only) copy of the same
    computation. A city.source='wikidata' row skipping this entirely used to
    silently drop actualCityName for anyone whose birth_city is a sub-city
    administrative unit but who resolves via Wikidata (most such cases now
    do, since Wikidata often has its own distinct, more precise entity per
    arrondissement/district) — e.g. "12th arrondissement of Paris" lost its
    "Paris" actualCityName the moment that person started resolving via
    Wikidata instead of Nominatim."""
    actual_name = strip_admin_qualifier(p.birth_city)
    country = cid(p.birth)

    if p.birth_lat is not None and p.birth_lon is not None:
        # The person's own Wikidata P19 claim already disambiguates this
        # exact place — trust it directly, skip the (city, country)
        # TEXT-keyed geocode_cache.json lookup entirely (which can't tell
        # apart two people sharing a city NAME but not the same actual place).
        return (p.birth_city, country, p.birth_lat, p.birth_lon,
                p.birth_population, actual_name, "wikidata")

    canonical = actual_name or p.birth_city
    sibling = wikidata_coords.get((canonical.strip().lower(), p.birth))
    if sibling is not None:
        # A DIFFERENT person already resolved this exact canonical city (same
        # name, same birth country) via Wikidata — adopt it rather than let
        # Nominatim resolve its own, independently-computed point for what's
        # the same real city (small but visible gaps otherwise — Amman was
        # ~1km, Wikidata's vs Nominatim's own center).
        lat, lon, population = sibling
        return (p.birth_city, country, lat, lon, population, actual_name, "wikidata")

    # geocode_cache.json is keyed by the CANONICAL (stripped) form too — see
    # geocode_birthplaces.py's collect_city_country_pairs — so every person
    # needing Nominatim under the same parent city name converges on the same
    # cache entry/coordinate, same reasoning as the Wikidata branches above.
    geo = geocode.get(f"{canonical}, {reg.display_name(p.birth)}")
    if not geo:  # absent, or a cached miss
        return (p.birth_city, country, None, None, None, actual_name, None)
    source = "override" if geo.get("addresstype") == "override" else "nominatim"
    return (p.birth_city, country, geo["lat"], geo["lon"], geo.get("population"),
            actual_name, source)


def get_or_create_city(db, city_id_of, row):
    """-> city.id for a (name, country, lat, lon, population, actual_name,
    source) row, inserting it the first time it's seen. Deduplicated on
    (name, country, lat, lon) — lat/lon are part of the key, not just
    (name, country): a bare (name, country) key would force every person
    sharing a city NAME into one row/one coordinate even when they're really
    different places (the Montreuil homonym bug this schema change fixes;
    see schema.sql's city comment)."""
    key = row[:4]
    if key not in city_id_of:
        cur = db.execute(
            "INSERT INTO city (name, country, lat, lon, population, actual_name, source) "
            "VALUES (?,?,?,?,?,?,?)", row)
        city_id_of[key] = cur.lastrowid
    return city_id_of[key]


# ── insert steps, in the order main() runs them ────────────────────────────

def create_db():
    """-> a connection to a freshly built, empty mundial.db (the file is a
    rebuildable artifact, so any existing one is simply discarded)."""
    DB_PATH.unlink(missing_ok=True)
    db = sqlite3.connect(DB_PATH)
    db.execute("PRAGMA foreign_keys = ON")
    db.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
    return db


def insert_countries(db, countries):
    """country + capital_name. is_wc2026 is the registry's 48-team field,
    matched on canonical display name."""
    wc2026 = reg.wc2026_nations()  # display names of the 48-team field
    for c in countries.values():
        iso2 = c["alpha2"].lower()
        name = reg.display_name(iso2)
        db.execute("INSERT INTO country VALUES (?,?,?,?,?,?,?,?)",
                   (c["id"], iso2, c.get("alpha3") or None, name,
                    c.get("population") or None,  # source uses 0 for "no data"
                    c.get("pop_year"),
                    1 if name in wc2026 else 0,
                    SQUAD_SIZE_OVERRIDES.get(iso2)))
        for lang, cap in (c.get("capital") or {}).items():
            db.execute("INSERT INTO capital_name VALUES (?,?,?)", (c["id"], lang, cap))


def insert_persons(db, persons, pids, af_ids_of, geocode):
    """person + af_person + the city rows person.birth_city points at."""
    wikidata_coords = collect_wikidata_coords(persons)
    city_id_of = {}
    af_used = 0
    for pid, p in zip(pids, persons):
        city_id = None
        if p.birth_city:
            city_id = get_or_create_city(db, city_id_of,
                                         resolve_city_row(p, geocode, wikidata_coords))
        db.execute("INSERT INTO person VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                   (pid, p.name, p.role, cid(p.nation), cid(p.birth), p.caps,
                    p.title if p.title != p.name else None, p.surname, p.shirt_number,
                    p.position, city_id))
        for af in af_ids_of.get((p.nation, p.title), []):
            db.execute("INSERT INTO af_person VALUES (?,?,?)", (af, p.role, pid))
            af_used += 1

    af_total = sum(len(ids) for ids in af_ids_of.values())
    if af_used != af_total:
        sys.exit(f"FATAL: {af_total - af_used} player_wiki entries matched no person "
                 f"in map_data — run build_player_wiki.py and build_json.py from the "
                 f"same squad state")


def insert_wiki_titles(db, persons, pids, wiki):
    """wiki_title -> the set of person names skipped over a duplicate-title
    conflict (they ship WITHOUT a wiki link; the anomaly gate tolerates
    exactly those). Walks pids in order so a conflict resolves
    deterministically — the first pid keeps the title, later ones are
    skipped."""
    title_of = dict(zip(pids, (p.title for p in persons)))
    skipped = set()
    for pid in sorted(title_of):
        for lang in LANGS:
            t = wiki[lang].get(title_of[pid])
            if t is None:
                continue
            try:
                db.execute("INSERT INTO wiki_title VALUES (?,?,?)", (pid, lang, t))
            except sqlite3.IntegrityError:
                name = db.execute("SELECT name FROM person WHERE pid=?", (pid,)).fetchone()[0]
                skipped.add(name)
    for name in sorted(skipped):
        print(f"  WARNING: wiki title conflict — '{name}' shares an article with "
              f"another person and ships WITHOUT a wiki link; fix the source title "
              f"(add_wiki_urls.py / player aliases)", file=sys.stderr)
    return skipped


def insert_elo_rankings(db, elo):
    """elo_ranking. Non-ISO entrants (Zanzibar, Tibet, …) carry a name
    instead of a country FK — exactly one of the two, never both."""
    for r in elo["rankings"]:
        country = cid(r["iso2"]) if r.get("iso2") else None
        db.execute("INSERT INTO elo_ranking VALUES (?,?,?,?,?,?)",
                   (country, None if country else r["name"],
                    r["rank"], r["pts"], r["fifaMember"], r["weirdo"]))


def insert_af_teams(db, r32):
    for t in r32["teams"]:
        db.execute("INSERT INTO af_team VALUES (?,?)", (cid(t["iso2"]), t["id"]))


def insert_team_status(db, fixtures):
    """team_status: every WC2026 team starts 'alive', a loss updates it."""
    eliminated, third_place = compute_eliminated(fixtures)
    for (country,) in db.execute("SELECT id FROM country WHERE is_wc2026 = 1").fetchall():
        db.execute("INSERT INTO team_status (country) VALUES (?)", (country,))
    for iso2, info in eliminated.items():
        lost_to = info.get("lostTo")
        db.execute("""UPDATE team_status SET status='eliminated', eliminated_round=?,
                     eliminated_date=?, eliminated_by=? WHERE country=?""",
                   (info["round"], info["date"], cid(lost_to) if lost_to else None, cid(iso2)))
    for iso2, info in third_place.items():
        db.execute("""UPDATE team_status SET third_place_result=?, third_place_date=?,
                     third_place_opponent=? WHERE country=?""",
                   (info["result"], info["date"], cid(info["opponent"]), cid(iso2)))


def insert_discipline(db, fixtures, discipline):
    """team_discipline, bucketed by stage (see compute_discipline). Every
    wc2026 team is seeded with a zero Group Stage row so the anomaly gate
    stays meaningful even before any fixture has finished."""
    totals = compute_discipline(fixtures["fixtures"], discipline["fixtures"])
    for (iso2,) in db.execute("SELECT iso2 FROM country WHERE is_wc2026 = 1").fetchall():
        totals.setdefault(iso2, {}).setdefault("Group Stage", zero_stage_totals())
    for iso2, stages in totals.items():
        for stage, t in stages.items():
            db.execute("INSERT INTO team_discipline VALUES (?,?,?,?,?,?,?)",
                       (cid(iso2), stage, t["matches"], t["fouls_committed"],
                        t["fouls_suffered"], t["yellow_cards"], t["red_cards"]))


def insert_provenance(db, countries, elo, r32, fixtures, discipline, geocode_all):
    """provenance: source + freshness per exported dataset."""
    pop_updated = max((c["pop_year"] for c in countries.values() if c.get("pop_year")),
                      default=None)
    for dataset, source, updated in (
            ("elo", elo["source"], elo["updated"]),
            ("r32", r32["source"], r32["updated"]),
            ("population", POP_SOURCE, pop_updated),
            ("team_status", fixtures["source"], fixtures["updated"]),
            ("discipline", discipline["source"], discipline["updated"]),
            ("geocode", geocode_all["source"], geocode_all["updated"])):
        db.execute("INSERT INTO provenance VALUES (?,?,?)", (dataset, source, updated))


def check_anomalies(db, skipped):
    """Fail the load (without committing) on any view_anomalies row. The only
    tolerated anomaly is the missing-EN-title consequence of a
    duplicate-title skip already warned about by insert_wiki_titles."""
    hard = [(a, d) for a, d in db.execute("SELECT * FROM view_anomalies")
            if not (a == "person without EN wiki title" and d in skipped)]
    if not hard:
        return
    for a, d in hard:
        print(f"  ANOMALY: {a}: {d}", file=sys.stderr)
    sys.exit(1)


def print_summary(db, added):
    def n(table):
        return db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    print(f"Wrote {DB_PATH}")
    eliminated_n = db.execute(
        "SELECT COUNT(*) FROM team_status WHERE status='eliminated'").fetchone()[0]
    geocoded_n = n("view_birthplace")
    print(f"  {n('country')} countries, {n('person')} persons ({added} new pids), "
          f"{n('af_person')} af ids, {n('wiki_title')} wiki titles, "
          f"{n('elo_ranking')} elo entries, {n('team_status')} teams tracked "
          f"({eliminated_n} eliminated), {n('team_discipline')} discipline rows, "
          f"{n('city')} cities ({geocoded_n} geocoded)")


def main():
    countries   = read_json(PIPELINE / "countries.json")
    map_data    = read_json(PIPELINE / "map_data.json")
    player_wiki = read_json(PIPELINE / "player_wiki.json")
    elo         = read_json(DATA / "elo_rank.json")
    r32         = read_json(PIPELINE / "r32_teams.json")
    discipline  = read_json(PIPELINE / "discipline_stats.json")
    geocode_all = read_json(PIPELINE / "geocode_cache.json")
    fixtures    = read_json(DATA / "fixtures.json")
    wiki        = {lang: read_json(PIPELINE / f"wiki_{lang}.json")["titles"] for lang in LANGS}

    db = create_db()
    insert_countries(db, countries)

    persons   = collect_persons(map_data)
    af_ids_of = index_af_ids(player_wiki)
    pids, added = assign_pids(persons, af_ids_of)
    insert_persons(db, persons, pids, af_ids_of, geocode_all["cities"])
    skipped = insert_wiki_titles(db, persons, pids, wiki)

    insert_elo_rankings(db, elo)
    insert_af_teams(db, r32)
    insert_team_status(db, fixtures["fixtures"])
    insert_discipline(db, fixtures, discipline)
    insert_provenance(db, countries, elo, r32, fixtures, discipline, geocode_all)

    check_anomalies(db, skipped)
    db.commit()
    print_summary(db, added)
    db.close()


if __name__ == "__main__":
    main()
