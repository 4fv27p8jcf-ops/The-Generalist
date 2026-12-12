"""
Upgraded v2 Local API backed by generalist_clean.db
--------------------------------------------------
Implements the locked HTTP contract (GET /search-drugs, POST /check-interactions,
plus GET /health) against the sorted 6-table SQLite database:
  - Canonical salt normalization on search & checking
  - 7,221 DDI pairs (salt-salt + class-based)
  - 44 unified food/lifestyle rules (oral-route gated)
  - Optional cumulative daily max-dose checking when `freq` or `doses_per_day` is sent
"""
import difflib
import glob
import json
import os
import re
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

try:
    from flask import Flask, jsonify, request
except ImportError:
    Flask = None

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "generalist_clean.db")
ORAL_ROUTES = {"oral"}
SYSTEMIC_DDI_ROUTES = {"oral", "injectable", "unknown"}
PRACTICAL_DDI_SQL = """
    SELECT salt_or_class_a, salt_or_class_b, severity, gap_hours, mechanism, action
    FROM ddi_rules
    WHERE source IN ('curated_opd_v2', 'local_rules', 'crediblemeds_list', 'onc_high_priority', 'world_vista')
       OR (
         source = 'interactions_json'
         AND mechanism NOT LIKE 'Possible % interaction%'
         AND mechanism NOT LIKE 'OSCAR clinical interaction%'
         AND mechanism NOT LIKE 'DDInter 2.0 classifies%'
         AND mechanism NOT LIKE 'High-priority clinical interaction%'
         AND mechanism NOT LIKE 'Clinical interaction between%'
       )
"""
FREQ_MULT = {"od": 1, "hs": 1, "bd": 2, "tds": 3, "qid": 4}
FOOD_TAG_NORM = {
    "vitamin k": "leafy_greens",
    "potassium": "salt_substitute",
    "caffeine": "tea_coffee",
    "vitamin a": "vitamin_a",
}

CURATED_CLASS_LABELS = {
    "NSAID": "Nonsteroidal Anti-inflammatory Drug (NSAID)",
    "PPI": "Proton Pump Inhibitor (acid reducer)",
    "ARB": "Angiotensin 2 Receptor Blocker (ARB)",
    "ACE-inhibitor": "ACE Inhibitor",
    "DHP-CCB": "Calcium Channel Blocker",
    "statin": "Statin (cholesterol-lowering)",
    "sulfonylurea": "Sulfonylurea (blood-sugar lowering)",
    "TCA": "Tricyclic Antidepressant",
    "antihistamine-1st-gen": "First-Generation Sedating Antihistamine",
    "sedative": "Sedative / Benzodiazepine",
    "loop diuretic": "Loop Diuretic",
    "corticosteroid": "Corticosteroid",
    "non-selective beta-blocker": "Beta-Blocker",
    "dopamine-blocker": "Dopamine-Blocking Medicine",
    "gabapentinoid": "Gabapentinoid",
    "tetracycline": "Tetracycline Antibiotic",
}

SYMPTOM_SIDER_TERMS = {
    "heartburn": ["dyspepsia", "heartburn", "gastritis", "gastrooesophageal reflux disease", "gastroesophageal reflux disease", "abdominal pain upper", "epigastric discomfort"],
    "acidity": ["dyspepsia", "heartburn", "gastritis", "gastrooesophageal reflux disease", "abdominal pain upper"],
    "gastritis": ["dyspepsia", "heartburn", "gastritis", "abdominal pain upper"],
    "ankle": ["oedema peripheral", "peripheral swelling", "oedema", "fluid retention"],
    "swelling": ["oedema peripheral", "peripheral swelling", "oedema", "fluid retention"],
    "dizziness": ["dizziness", "dizziness postural", "vertigo", "presyncope"],
    "drowsiness": ["somnolence", "sedation", "lethargy", "fatigue"],
    "constipation": ["constipation"],
    "nausea": ["nausea", "vomiting"],
    "cough": ["cough", "dry cough"],
}

GERIATRIC_ACTION_KEYWORDS = (
    "cautious", "caution", "higher plasma", "reduced clearance", "decreased clearance",
    "renal function", "hepatic", "lower starting", "low end", "greater sensitivity",
    "greater frequency", "adverse reaction", "hypotension", "sedation", "confusion",
    "falls", "monitor", "avoid", "prolong", "toxicity",
)

MAX_BODY_BYTES = 64 * 1024
MAX_MEDS_PER_CHECK = 50
MAX_LIST_ITEMS = 50
MAX_QUERY_LEN = 100
MAX_SEARCH_LIMIT = 25

ALLOWED_ORIGIN_RE = re.compile(
    r"^(?:https://lumi-med\.vercel\.app|https?://(?:localhost|127\.0\.0\.1)(?::\d{1,5})?)$"
)
EXTRA_CORS_ORIGINS = {
    o.strip() for o in os.environ.get("EXTRA_CORS_ORIGINS", "").split(",") if o.strip()
}

app = Flask(__name__) if Flask else None
if app is not None:
    app.config["MAX_CONTENT_LENGTH"] = MAX_BODY_BYTES

_DB_LOCK = threading.Lock()
_DB_READY = False
_CACHE_LOCK = threading.Lock()
_STATIC_CACHE = None
_THREAD_LOCAL = threading.local()


def _reassemble_db_if_needed():
    """If generalist_clean.db isn't present, reassemble generalist_db_part_*.bin chunks safely once."""
    global _DB_READY
    if _DB_READY and os.path.exists(DB_PATH):
        return
    with _DB_LOCK:
        if os.path.exists(DB_PATH):
            _DB_READY = True
            return
        parts = sorted(glob.glob(os.path.join(BASE_DIR, "generalist_db_part_*.bin")))
        if not parts:
            raise FileNotFoundError("Neither generalist_clean.db nor generalist_db_part_*.bin found")
        tmp_path = f"{DB_PATH}.tmp.{os.getpid()}"
        with open(tmp_path, "wb") as out:
            for part in parts:
                with open(part, "rb") as f:
                    while True:
                        chunk = f.read(1024 * 1024)
                        if not chunk:
                            break
                        out.write(chunk)
        os.replace(tmp_path, DB_PATH)
        _DB_READY = True
        print(f"[startup] Reassembled {len(parts)} parts into {DB_PATH}", flush=True)


def get_conn():
    """Return a cached thread-local read-only SQLite connection tuned for fast lookups."""
    _reassemble_db_if_needed()
    key = (DB_PATH, os.getpid())
    conn = getattr(_THREAD_LOCAL, "conn", None)
    if conn is not None and getattr(_THREAD_LOCAL, "conn_key", None) == key:
        return conn
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass
    try:
        conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, check_same_thread=False)
    except sqlite3.OperationalError:
        conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    for pragma in (
        "PRAGMA query_only = 1",
        "PRAGMA temp_store = MEMORY",
        "PRAGMA cache_size = -16000",
        "PRAGMA mmap_size = 134217728",
    ):
        try:
            conn.execute(pragma)
        except sqlite3.DatabaseError:
            pass
    _THREAD_LOCAL.conn = conn
    _THREAD_LOCAL.conn_key = key
    return conn


def is_oral(route):
    return route in ORAL_ROUTES or route == "unknown"


def is_systemic_ddi(route):
    return route in SYSTEMIC_DDI_ROUTES


def _load_tags_by_salt(conn, rule_kind):
    out = {}
    for s_or_c, tag in conn.execute(
        "SELECT salt_or_class, trigger_tag FROM food_lifestyle_rules WHERE rule_kind=?",
        (rule_kind,),
    ).fetchall():
        out.setdefault(s_or_c, set()).add(tag)
    return out


def _load_salt_classes(conn):
    out = {}
    for sid, cls_json in conn.execute("SELECT salt_id, classes_json FROM salts").fetchall():
        out[sid] = json.loads(cls_json)
    return out


def _get_static_cache(conn):
    """Load read-only lookup tables once in memory for fast request handling."""
    global _STATIC_CACHE
    if _STATIC_CACHE is not None:
        return _STATIC_CACHE
    with _CACHE_LOCK:
        if _STATIC_CACHE is not None:
            return _STATIC_CACHE
        ddi_index = {}
        rank = {"major": 0, "moderate": 1, "minor": 2}
        for a, b, sev, gap, mech, action in conn.execute(PRACTICAL_DDI_SQL).fetchall():
            pair = tuple(sorted([a, b]))
            prev = ddi_index.get(pair)
            if prev is None or rank.get(sev, 2) < rank.get(prev[0], 2):
                ddi_index[pair] = (sev, gap, mech, action)

        banned_map = {}
        for bname, act, notif, ndate, snote, surl, sjson in conn.execute(
            "SELECT name, action, notification, notice_date, status_note, source_url, salts_json FROM cdsco_banned_fdcs WHERE action IN ('prohibited','restricted') AND formulation_specific=0"
        ).fetchall():
            salts_key = tuple(json.loads(sjson))
            if len(salts_key) >= 2:
                banned_map[salts_key] = (bname, act, notif, ndate, snote, surl)

        ja_by_salts = {}
        for scode, gname, usize, mrp, sjson in conn.execute(
            "SELECT drug_code, generic_name, unit_size, mrp, salts_json FROM jan_aushadhi_catalog"
        ).fetchall():
            bucket = ja_by_salts.setdefault(sjson, [])
            if len(bucket) < 3:
                bucket.append({"drug_code": scode, "generic_name": gname, "unit_size": usize, "mrp": mrp})

        clinical_notes_by_salt = {
            sid: (pnote, lnote, gnote, pflag, lflag)
            for sid, pnote, lnote, gnote, pflag, lflag in conn.execute(
                "SELECT salt_id, pregnancy_note, lactation_note, geriatric_note, pregnancy_flag, lactation_flag FROM salt_clinical_notes"
            ).fetchall()
        }

        max_doses_by_salt = {
            sid: (amax, aunit, emax, eunit, st)
            for sid, amax, aunit, emax, eunit, st in conn.execute(
                "SELECT salt_id, adult_max_val, adult_max_unit, elderly_max_val, elderly_max_unit, status FROM max_doses"
            ).fetchall()
        }

        rxclasses_by_salt = {
            sid: json.loads(epc_json or "[]")
            for sid, epc_json in conn.execute("SELECT salt_id, epc_json FROM salt_rxclasses").fetchall()
        }

        counts = {
            "brands": conn.execute("SELECT COUNT(*) FROM brands").fetchone()[0],
            "salts": conn.execute("SELECT COUNT(*) FROM salts").fetchone()[0],
            "ddi_rules": conn.execute("SELECT COUNT(*) FROM ddi_rules").fetchone()[0],
            "practical_ddi_rules": len(ddi_index),
            "food_lifestyle_rules": conn.execute("SELECT COUNT(*) FROM food_lifestyle_rules").fetchone()[0],
        }

        _STATIC_CACHE = {
            "salt_classes": _load_salt_classes(conn),
            "food_by_salt": _load_tags_by_salt(conn, "food"),
            "lifestyle_by_salt": _load_tags_by_salt(conn, "lifestyle"),
            "ddi_index": ddi_index,
            "banned_map": banned_map,
            "ja_by_salts": ja_by_salts,
            "clinical_notes_by_salt": clinical_notes_by_salt,
            "max_doses_by_salt": max_doses_by_salt,
            "rxclasses_by_salt": rxclasses_by_salt,
            "counts": counts,
            "food_rules": conn.execute(
                "SELECT salt_or_class, trigger_tag, severity, message FROM food_lifestyle_rules WHERE rule_kind='food'"
            ).fetchall(),
            "lifestyle_rules": conn.execute(
                "SELECT salt_or_class, trigger_tag, severity, title, message, action FROM food_lifestyle_rules WHERE rule_kind='lifestyle'"
            ).fetchall(),
            "timing_rules": conn.execute(
                "SELECT salt_or_class, bad_slots_json, severity, title, message, action FROM food_lifestyle_rules WHERE rule_kind='timing'"
            ).fetchall(),
        }
        return _STATIC_CACHE


def tags_for_salts(salts, salt_classes, by_salt):
    tags = set()
    for s in salts:
        tags.update(by_salt.get(s, ()))
        for c in salt_classes.get(s, ()):
            tags.update(by_salt.get(f"class:{c}", ()))
    return sorted(tags)


def search_drugs_v2(query, limit=10):
    q = str(query or "").strip().lower()[:MAX_QUERY_LEN]
    if len(q) < 2:
        return {"results": []}
    try:
        limit = max(1, min(int(limit or 10), MAX_SEARCH_LIMIT))
    except (TypeError, ValueError):
        limit = 10

    conn = get_conn()
    cur = conn.cursor()
    cache = _get_static_cache(conn)
    salt_classes = cache["salt_classes"]
    food_by_salt = cache["food_by_salt"]
    lifestyle_by_salt = cache["lifestyle_by_salt"]

    rows = []
    seen_ids = set()

    def _add_rows(cand_rows):
        for bid, name, route in cand_rows:
            if bid not in seen_ids:
                rows.append((bid, name, route))
                seen_ids.add(bid)
                if len(rows) >= limit:
                    break

    # 1. Indexed prefix match on brand name (uses idx_clean_brands_name directly)
    _add_rows(
        cur.execute(
            "SELECT brand_id, name, route FROM brands WHERE active=1 AND name_lower >= ? AND name_lower < ? LIMIT ?",
            (q, q + "\uffff", limit),
        ).fetchall()
    )

    # 2. Fast exact salt / salt_alias lookup via idx_bi_salt before falling back to full-table LIKE
    alias_row = cur.execute("SELECT salt_id FROM salt_aliases WHERE alias=?", (q,)).fetchone()
    salt_q = alias_row[0] if alias_row else q
    exact_salt_row = cur.execute("SELECT salt_id FROM salts WHERE salt_id=?", (salt_q,)).fetchone()
    if len(rows) < limit and exact_salt_row:
        cand_ids = [
            r[0]
            for r in cur.execute(
                "SELECT DISTINCT brand_id FROM brand_ingredients WHERE salt_id=? LIMIT ?",
                (salt_q, limit * 2),
            ).fetchall()
            if r[0] not in seen_ids
        ]
        if cand_ids:
            ph = ",".join("?" * len(cand_ids))
            _add_rows(
                cur.execute(
                    f"SELECT brand_id, name, route FROM brands WHERE active=1 AND brand_id IN ({ph})",
                    cand_ids,
                ).fetchall()
            )

    # 3. Brand substring match
    if len(rows) < limit:
        _add_rows(
            cur.execute(
                "SELECT brand_id, name, route FROM brands WHERE active=1 AND name_lower LIKE ? LIMIT ?",
                ("%" + q + "%", limit * 3),
            ).fetchall()
        )

    # 4. Indexed prefix / fallback substring salt search
    if len(rows) < limit:
        cand_ids = [
            r[0]
            for r in cur.execute(
                "SELECT DISTINCT brand_id FROM brand_ingredients WHERE salt_id >= ? AND salt_id < ? LIMIT ?",
                (salt_q, salt_q + "\uffff", limit * 3),
            ).fetchall()
            if r[0] not in seen_ids
        ]
        if not cand_ids:
            cand_ids = [
                r[0]
                for r in cur.execute(
                    "SELECT DISTINCT brand_id FROM brand_ingredients WHERE salt_id LIKE ? LIMIT ?",
                    ("%" + salt_q + "%", limit * 3),
                ).fetchall()
                if r[0] not in seen_ids
            ]
        if cand_ids:
            ph = ",".join("?" * len(cand_ids))
            _add_rows(
                cur.execute(
                    f"SELECT brand_id, name, route FROM brands WHERE active=1 AND brand_id IN ({ph})",
                    cand_ids,
                ).fetchall()
            )

    # 5. Indexed typo fallback for >= 3 char queries
    if len(rows) < 3 and len(q) >= 3:
        all_rows = cur.execute(
            "SELECT brand_id, name, name_lower, route FROM brands WHERE active=1 AND name_lower >= ? AND name_lower < ? LIMIT 6000",
            (q[0], q[0] + "\uffff"),
        ).fetchall()
        scored = []
        for bid, name, nl, route in all_rows:
            if bid in seen_ids:
                continue
            ratio = difflib.SequenceMatcher(None, q, nl[:len(q) + 3]).ratio()
            if ratio >= 0.6:
                scored.append((ratio, bid, name, route))
        scored.sort(key=lambda x: -x[0])
        _add_rows([(bid, name, route) for _, bid, name, route in scored[:limit]])

    selected = rows[:limit]
    ings_by_brand = {}
    if selected:
        sel_ids = [r[0] for r in selected]
        ph_ing = ",".join("?" * len(sel_ids))
        for bid, sid, val, unit, src in cur.execute(
            f"SELECT brand_id, salt_id, strength_val, strength_unit, strength_source FROM brand_ingredients WHERE brand_id IN ({ph_ing})",
            sel_ids,
        ).fetchall():
            ings_by_brand.setdefault(bid, []).append((sid, val, unit, src))

    out = []
    for bid, name, route in selected:
        salts = []
        strengths = []
        for sid, val, unit, src in ings_by_brand.get(bid, ()):
            if sid not in salts:
                salts.append(sid)
            strengths.append({"salt": sid, "val": val, "unit": unit, "source": src})
        out.append({
            "id": bid,
            "name": name,
            "salts": salts,
            "strengths": strengths,
            "route": route,
            "food_tags": tags_for_salts(salts, salt_classes, food_by_salt) if is_oral(route) else [],
            "lifestyle_tags": tags_for_salts(salts, salt_classes, lifestyle_by_salt),
        })

    return {"results": out}


def _keys_for_salt(sid, salt_classes):
    return [sid] + [f"class:{c}" for c in salt_classes.get(sid, [])]


def _as_str_list(val, field_name, max_items=MAX_LIST_ITEMS):
    if val is None:
        return []
    if not isinstance(val, list):
        raise ValueError(f"Field '{field_name}' must be a list")
    if len(val) > max_items:
        raise ValueError(f"Field '{field_name}' exceeds maximum of {max_items} items")
    out = []
    for item in val:
        if not isinstance(item, (str, int, float)):
            raise ValueError(f"Field '{field_name}' contains an invalid item type")
        s = str(item).strip()[:120]
        if s:
            out.append(s)
    return out


def _as_dict(val, field_name):
    if val is None:
        return {}
    if not isinstance(val, dict):
        raise ValueError(f"Field '{field_name}' must be an object")
    if len(val) > MAX_MEDS_PER_CHECK:
        raise ValueError(f"Field '{field_name}' exceeds maximum entries")
    return val


def check_interactions_v2(payload):
    if not isinstance(payload, dict):
        raise ValueError("Payload must be a JSON object")

    ongoing = _as_str_list(payload.get("ongoing_medications"), "ongoing_medications", MAX_MEDS_PER_CHECK)
    new_rx = _as_str_list(payload.get("new_prescriptions"), "new_prescriptions", MAX_MEDS_PER_CHECK)
    all_drug_ids = ongoing + new_rx
    if len(all_drug_ids) > MAX_MEDS_PER_CHECK:
        raise ValueError(f"Too many medications in one request (max {MAX_MEDS_PER_CHECK})")

    route_overrides = _as_dict(payload.get("route_overrides"), "route_overrides")
    strength_overrides = _as_dict(payload.get("strength_overrides"), "strength_overrides")
    freq_by_id = _as_dict(payload.get("frequencies"), "frequencies")
    slots_by_id = _as_dict(payload.get("slots"), "slots")
    patient_obj = payload.get("patient") or {}
    if not isinstance(patient_obj, dict):
        raise ValueError("Field 'patient' must be an object")

    is_pregnant = bool(payload.get("pregnant") or patient_obj.get("pregnant"))
    raw_age = patient_obj.get("age", payload.get("age"))
    try:
        patient_age = int(raw_age) if raw_age not in (None, "") else None
    except (TypeError, ValueError):
        patient_age = None
    symptoms_input = _as_str_list(payload.get("symptoms"), "symptoms", MAX_LIST_ITEMS)
    diet_input = _as_str_list(payload.get("diet"), "diet", MAX_LIST_ITEMS)
    lifestyle_raw = _as_str_list(payload.get("lifestyle"), "lifestyle", MAX_LIST_ITEMS)

    conn = get_conn()
    cur = conn.cursor()
    cache = _get_static_cache(conn)
    salt_classes = cache["salt_classes"]

    unknown_drugs = []
    salt_sources = {}
    ddi_eligible_sources = {}
    food_eligible_sources = {}
    daily_mg_totals = {}  # salt_id -> {"mg": float, "brands": list}
    resolved_brands = []  # (drug_id, brand_name, route, salts_list)

    brand_meta = {}
    ings_by_brand = {}
    if all_drug_ids:
        unique_ids = list(dict.fromkeys(all_drug_ids))
        ph_b = ",".join("?" * len(unique_ids))
        for bid, bname, broute in cur.execute(
            f"SELECT brand_id, name, route FROM brands WHERE brand_id IN ({ph_b})",
            unique_ids,
        ).fetchall():
            brand_meta[bid] = (bname, broute)
        for bid, sid, val, unit in cur.execute(
            f"SELECT brand_id, salt_id, strength_val, strength_unit FROM brand_ingredients WHERE brand_id IN ({ph_b})",
            unique_ids,
        ).fetchall():
            ings_by_brand.setdefault(bid, []).append((sid, val, unit))

    for drug_id in all_drug_ids:
        brow = brand_meta.get(drug_id)
        if brow is None:
            unknown_drugs.append(drug_id)
            continue
        brand_name, brand_route = brow
        route = route_overrides.get(drug_id, brand_route)
        ings = ings_by_brand.get(drug_id, ())

        f_val = freq_by_id.get(drug_id)
        mult = f_val if isinstance(f_val, (int, float)) else FREQ_MULT.get(str(f_val or "").lower())
        manual_mg = None
        if len(ings) == 1 and drug_id in strength_overrides:
            try:
                ov = float(strength_overrides[drug_id])
                if ov > 0:
                    manual_mg = ov
            except (TypeError, ValueError):
                manual_mg = None

        brand_salts = []
        for sid, val, unit in ings:
            if sid not in brand_salts:
                brand_salts.append(sid)
            src_obj = {"drug_id": drug_id, "drug_name": brand_name}
            salt_sources.setdefault(sid, []).append(src_obj)
            if is_systemic_ddi(route):
                ddi_eligible_sources.setdefault(sid, []).append(src_obj)
            if is_oral(route):
                food_eligible_sources.setdefault(sid, []).append(src_obj)
                if mult and val is not None and unit in ("mg", "g", "mcg"):
                    mg_val = val * 1000.0 if unit == "g" else (val / 1000.0 if unit == "mcg" else val)
                    entry = daily_mg_totals.setdefault(sid, {"mg": 0.0, "brands": []})
                    entry["mg"] += mg_val * mult
                    if brand_name not in entry["brands"]:
                        entry["brands"].append(brand_name)
                elif mult and val is None and manual_mg is not None:
                    entry = daily_mg_totals.setdefault(sid, {"mg": 0.0, "brands": []})
                    entry["mg"] += manual_mg * mult
                    if brand_name not in entry["brands"]:
                        entry["brands"].append(brand_name)

        resolved_brands.append((drug_id, brand_name, route, sorted(brand_salts)))

    # 1. Duplicates (canonical salt_id)
    duplicates = []
    for sid, sources in salt_sources.items():
        if len({s["drug_id"] for s in sources}) > 1:
            duplicates.append({
                "salt": sid,
                "found_in": sources,
                "message": f"'{sid}' appears in more than one of your medicines.",
            })

    # 1b. Same therapeutic class duplicates (2+ distinct salts sharing an FDA EPC or curated class across separate meds)
    class_duplicates = []
    salts_in_db = list(salt_sources.keys())
    if len(salts_in_db) >= 2:
        epc_map = cache["rxclasses_by_salt"]
        class_members = {}  # class_label -> set of salt_ids
        for sid in salts_in_db:
            labels = list(epc_map.get(sid, []))
            for c in salt_classes.get(sid, []):
                lbl = CURATED_CLASS_LABELS.get(c)
                if lbl and lbl not in labels:
                    labels.append(lbl)
            for lbl in labels:
                class_members.setdefault(lbl, set()).add(sid)

        seen_salt_sets = set()
        # Sort so more specific / curated labels are kept once per unique salt combo
        for lbl, member_salts in sorted(class_members.items(), key=lambda kv: (-len(kv[1]), -len(kv[0]), kv[0])):
            if len(member_salts) < 2:
                continue
            involved_sources = []
            seen_dids = set()
            for sid in sorted(member_salts):
                for s in salt_sources[sid]:
                    if s["drug_id"] not in seen_dids:
                        seen_dids.add(s["drug_id"])
                        involved_sources.append({**s, "salt": sid})
            if len(seen_dids) < 2:
                continue
            salt_sig = tuple(sorted(member_salts))
            if salt_sig in seen_salt_sets:
                continue
            seen_salt_sets.add(salt_sig)
            class_duplicates.append({
                "drug_class": lbl,
                "salts": list(salt_sig),
                "found_in": involved_sources,
                "severity": "moderate",
                "message": f"Two different medicines belong to the same class ({lbl}: {', '.join(salt_sig)}). Confirm both are intentionally prescribed.",
            })

    # 2. Clinically relevant drug-drug interactions (3-tier severity, systemic routes, no same-FDC self-flags)
    salts_present = list(ddi_eligible_sources.keys())
    ddi_index = cache["ddi_index"]

    drug_drug_interactions = []
    seen_salt_pairs = set()
    for i in range(len(salts_present)):
        for j in range(i + 1, len(salts_present)):
            sa, sb = salts_present[i], salts_present[j]
            ids_a = {x["drug_id"] for x in ddi_eligible_sources[sa]}
            ids_b = {x["drug_id"] for x in ddi_eligible_sources[sb]}
            if ids_a == ids_b and len(ids_a) == 1:
                continue  # Both salts come solely from the same single FDC product
            spair = tuple(sorted([sa, sb]))
            if spair in seen_salt_pairs:
                continue
            best_hit = None
            for ka in _keys_for_salt(sa, salt_classes):
                for kb in _keys_for_salt(sb, salt_classes):
                    hit = ddi_index.get(tuple(sorted([ka, kb])))
                    if hit:
                        rank = {"major": 0, "moderate": 1, "minor": 2}
                        if best_hit is None or rank.get(hit[0], 2) < rank.get(best_hit[0], 2):
                            best_hit = hit
            if best_hit:
                sev, gap, mech, action = best_hit
                seen_salt_pairs.add(spair)
                api_sev = "severe" if sev == "major" else ("minor" if sev == "minor" else "moderate")
                drug_drug_interactions.append({
                    "drugs": [sa, sb],
                    "brands_involved": {sa: ddi_eligible_sources[sa], sb: ddi_eligible_sources[sb]},
                    "severity": api_sev,
                    "severity_tier": sev,
                    "message": mech or f"Possible {api_sev} interaction between {sa} and {sb}.",
                    "action": action or "Confirm with your prescribing doctor before making any changes.",
                })

    # 3. Drug-food interactions (unified tags)
    raw_diet = {f.lower() for f in diet_input}
    diet = {FOOD_TAG_NORM.get(t, t) for t in raw_diet} | raw_diet
    drug_food_interactions = []
    if diet:
        food_rules = cache["food_rules"]
        seen_food = set()
        for sid, sources in food_eligible_sources.items():
            keys = set(_keys_for_salt(sid, salt_classes))
            for sc, tag, sev, msg in food_rules:
                if sc in keys and tag in diet:
                    fkey = (sid, tag)
                    if fkey in seen_food:
                        continue
                    seen_food.add(fkey)
                    drug_food_interactions.append({
                        "salt": sid,
                        "food": tag,
                        "brands_involved": sources,
                        "severity": "severe" if sev == "major" else "moderate",
                        "message": msg,
                    })

    # 4. Cumulative daily dose check (oral/systemic limits from max_doses, including age >= 65 caps)
    dose_warnings = []
    max_doses_by_salt = cache["max_doses_by_salt"]
    for sid, info in daily_mg_totals.items():
        md = max_doses_by_salt.get(sid)
        if not md:
            continue
        max_val, max_unit, eld_val, eld_unit, status = md
        use_elderly = patient_age is not None and patient_age >= 65 and eld_val is not None
        limit_val, limit_unit = (eld_val, eld_unit or max_unit or "mg") if use_elderly else (max_val, max_unit)
        if limit_val is None:
            continue
        max_mg = limit_val * 1000.0 if limit_unit == "g" else (limit_val / 1000.0 if limit_unit == "mcg" else limit_val)
        if info["mg"] > max_mg:
            scope = "age 65+ label limit" if use_elderly else "reference adult limit"
            dose_warnings.append({
                "salt": sid,
                "total_daily_mg": round(info["mg"], 2),
                "adult_max_mg": round(max_mg, 2),
                "brands_involved": info["brands"],
                "status": status,
                "message": f"Estimated total oral {sid} ({round(info['mg'], 1)} mg/day) exceeds {scope} ({round(max_mg, 1)} mg/day).",
            })

    # 5. CDSCO Section 26A prohibited/restricted FDC check (unqualified combinations only to avoid SR/pediatric false positives)
    cdsco_warnings = []
    banned_map = cache["banned_map"]

    for did, bname, _, bsalts in resolved_brands:
        hit = banned_map.get(tuple(bsalts))
        if hit:
            fdc_name, act, notif, ndate, snote, surl = hit
            cdsco_warnings.append({
                "drug_id": did,
                "brand_name": bname,
                "salts": bsalts,
                "action": act,
                "notification": notif,
                "notice_date": ndate,
                "severity": "severe" if act == "prohibited" else "moderate",
                "message": f"{bname} contains a combination ({' + '.join(bsalts)}) listed as {act} by CDSCO ({notif}, {ndate}). {snote}",
                "source_url": surl,
            })

    # 6. Lifestyle warnings (driving_drowsiness & sun_sensitivity always; smoking if confirmed)
    lifestyle_input = {x.lower() for x in lifestyle_raw} | diet
    lifestyle_rules = cache["lifestyle_rules"]
    lifestyle_warnings = []
    seen_life = set()
    for sid, sources in salt_sources.items():
        keys = set(_keys_for_salt(sid, salt_classes))
        for sc, tag, sev, title, msg, act in lifestyle_rules:
            if sc not in keys:
                continue
            if tag == "smoking" and "smoking" not in lifestyle_input:
                continue
            lkey = (sid, tag)
            if lkey in seen_life:
                continue
            seen_life.add(lkey)
            lifestyle_warnings.append({
                "salt": sid,
                "tag": tag,
                "brands_involved": sources,
                "severity": "severe" if sev == "major" else ("minor" if sev == "minor" else "moderate"),
                "title": title,
                "message": msg,
                "action": act,
            })

    # 7. Timing warnings (using optional `slots` map {drug_id: [...]})
    timing_warnings = []
    if slots_by_id:
        timing_rules = cache["timing_rules"]
        for did, bname, _, bsalts in resolved_brands:
            d_slots = set(slots_by_id.get(did) or [])
            if not d_slots:
                continue
            for sid in bsalts:
                keys = set(_keys_for_salt(sid, salt_classes))
                for sc, bad_json, sev, title, msg, act in timing_rules:
                    if sc in keys:
                        bad_slots = set(json.loads(bad_json or "[]"))
                        overlap = sorted(d_slots & bad_slots)
                        if overlap:
                            timing_warnings.append({
                                "drug_id": did,
                                "brand_name": bname,
                                "salt": sid,
                                "bad_slots": overlap,
                                "severity": "severe" if sev == "major" else ("minor" if sev == "minor" else "moderate"),
                                "title": title,
                                "message": msg,
                                "action": act,
                            })

    # 8. Pregnancy & Lactation clinical notes (from openFDA + NIH LactMed when pregnant/breastfeeding)
    pregnancy_lactation_notes = []
    clinical_notes_by_salt = cache["clinical_notes_by_salt"]
    if is_pregnant:
        for sid, sources in salt_sources.items():
            row = clinical_notes_by_salt.get(sid)
            if row and (row[3] or row[4]):
                pregnancy_lactation_notes.append({
                    "salt": sid,
                    "brands_involved": sources,
                    "pregnancy_flag": row[3],
                    "lactation_flag": row[4],
                    "pregnancy_note": row[0],
                    "lactation_note": row[1],
                })

    # 9. Jan Aushadhi affordable generic alternatives (matching exact canonical salt combo)
    jan_aushadhi_alternatives = []
    ja_by_salts = cache["ja_by_salts"]
    seen_ja_salts = set()
    for did, bname, _, bsalts in resolved_brands:
        skey = json.dumps(bsalts)
        if skey in seen_ja_salts:
            continue
        seen_ja_salts.add(skey)
        ja_hits = ja_by_salts.get(skey)
        if ja_hits:
            jan_aushadhi_alternatives.append({
                "for_brand": bname,
                "salts": bsalts,
                "options": ja_hits,
            })

    # 10. Age >= 65 FDA geriatric cautions (from salt_clinical_notes.geriatric_note)
    geriatric_notes = []
    if patient_age is not None and patient_age >= 65:
        for sid, sources in salt_sources.items():
            row = clinical_notes_by_salt.get(sid)
            raw_gn = (row[2] if row else "") or ""
            cleaned_gn = re.sub(r"^(?:\d+(?:\.\d+)?\s*)?Geriatric\s+Use\s*[:\-]?\s*", "", raw_gn, flags=re.I).strip()
            gl = cleaned_gn.lower()
            if cleaned_gn and any(k in gl for k in GERIATRIC_ACTION_KEYWORDS):
                geriatric_notes.append({
                    "salt": sid,
                    "brands_involved": sources,
                    "severity": "moderate" if any(k in gl for k in ("avoid", "higher plasma", "cautious", "falls", "confusion", "toxicity", "reduced clearance")) else "minor",
                    "geriatric_note": cleaned_gn[:320],
                })

    # 11. Reported symptom vs SIDER 4.1 known side effects (neutral educational context, non-diagnostic)
    symptom_side_effect_hints = []
    if symptoms_input and salt_sources:
        salts_present_s = list(salt_sources.keys())
        ph_sym = ",".join("?" * len(salts_present_s))
        sider_by_salt = {}
        for sid, se in cur.execute(
            f"SELECT salt_id, lower(side_effect) FROM sider_side_effects WHERE salt_id IN ({ph_sym})",
            salts_present_s,
        ).fetchall():
            sider_by_salt.setdefault(sid, set()).add(se)

        seen_sym_salt = set()
        for sym_label in symptoms_input:
            sl = sym_label.lower()
            if sl == "other":
                continue
            target_terms = []
            for key_kw, terms in SYMPTOM_SIDER_TERMS.items():
                if key_kw in sl:
                    target_terms.extend(terms)
            if not target_terms:
                tokens = [w for w in re.findall(r"[a-z]{4,}", sl) if w not in ("with", "after", "since", "pain", "more")]
                target_terms = tokens or [sl]
            target_set = set(target_terms)

            for sid, sources in salt_sources.items():
                se_set = sider_by_salt.get(sid)
                if not se_set:
                    continue
                exact_hits = sorted(se_set & target_set)
                if not exact_hits and len(target_set) <= 3:
                    # fallback word match for custom symptoms
                    exact_hits = sorted({se for se in se_set for t in target_set if t in se})[:3]
                if exact_hits:
                    k_pair = (sym_label, sid)
                    if k_pair in seen_sym_salt:
                        continue
                    seen_sym_salt.add(k_pair)
                    shown_terms = ", ".join(exact_hits[:3])
                    symptom_side_effect_hints.append({
                        "symptom": sym_label,
                        "salt": sid,
                        "brands_involved": sources,
                        "matched_terms": exact_hits[:5],
                        "message": f"Known side effect reference (SIDER 4.1): {shown_terms} is listed among possible side effects of {sid}. This does not prove the medicine caused your symptom — mention it to your doctor.",
                    })

    issues_found = bool(
        duplicates or class_duplicates or drug_drug_interactions or drug_food_interactions
        or unknown_drugs or dose_warnings or cdsco_warnings
        or lifestyle_warnings or timing_warnings or pregnancy_lactation_notes
        or geriatric_notes or symptom_side_effect_hints
    )
    if (
        drug_drug_interactions or duplicates or class_duplicates or drug_food_interactions
        or dose_warnings or cdsco_warnings or lifestyle_warnings
        or timing_warnings or pregnancy_lactation_notes or geriatric_notes
        or symptom_side_effect_hints
    ):
        summary = "We found possible issues or clinical notes for your medicine list. Please show this result to your doctor before making any changes."
    elif unknown_drugs:
        summary = "Some medicines could not be checked because they weren't found in our database. Nothing was flagged among the ones we could check, based on the checks in our database."
    else:
        summary = "Nothing was flagged for duplicate medicines or known interactions among the medicines checked, based on the checks in our database."

    return {
        "status": "ok",
        "issues_found": issues_found,
        "duplicates": duplicates,
        "class_duplicates": class_duplicates,
        "unknown_drugs": unknown_drugs,
        "drug_drug_interactions": drug_drug_interactions,
        "drug_food_interactions": drug_food_interactions,
        "dose_warnings": dose_warnings,
        "cdsco_warnings": cdsco_warnings,
        "lifestyle_warnings": lifestyle_warnings,
        "timing_warnings": timing_warnings,
        "pregnancy_lactation_notes": pregnancy_lactation_notes,
        "geriatric_notes": geriatric_notes,
        "symptom_side_effect_hints": symptom_side_effect_hints,
        "jan_aushadhi_alternatives": jan_aushadhi_alternatives,
        "patient_summary": summary,
        "disclaimer": "This is not medical advice. Always consult your doctor before changing any medication.",
    }


def _allowed_origin(origin):
    if not origin:
        return None
    if origin in EXTRA_CORS_ORIGINS or ALLOWED_ORIGIN_RE.match(origin):
        return origin
    return None


def health_v2():
    conn = get_conn()
    cache = _get_static_cache(conn)
    return {"status": "ok", "db": "generalist_clean.db", **cache["counts"]}


if app is not None:
    try:
        info = health_v2()
        print(
            f"[startup] generalist_clean.db loaded OK - {info['brands']} brands, {info['salts']} salts, {info['ddi_rules']} DDI rules",
            flush=True,
        )
    except Exception as e:
        print(f"[startup] ERROR loading generalist_clean.db: {e}", flush=True)

    @app.after_request
    def add_security_and_cors_headers(response):
        allowed = _allowed_origin(request.headers.get("Origin"))
        if allowed:
            response.headers["Access-Control-Allow-Origin"] = allowed
            response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
            response.headers["Access-Control-Allow-Headers"] = "Content-Type"
        response.headers["Vary"] = "Origin"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        if "Cache-Control" not in response.headers:
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.errorhandler(413)
    def payload_too_large(_err):
        return jsonify({"status": "error", "message": "Request body too large"}), 413

    @app.route("/", methods=["GET"])
    def root_endpoint():
        return jsonify({"service": "The Generalist v2 API", **health_v2()})

    @app.route("/health", methods=["GET"])
    def health_endpoint():
        resp = jsonify(health_v2())
        resp.headers["Cache-Control"] = "no-cache"
        return resp

    @app.route("/search-drugs", methods=["GET", "OPTIONS"])
    def search_drugs_endpoint():
        if request.method == "OPTIONS":
            return "", 204
        q = request.args.get("q", "")
        limit = request.args.get("limit", 10, type=int)
        try:
            resp = jsonify(search_drugs_v2(q, limit=limit))
            resp.headers["Cache-Control"] = "public, max-age=300"
            return resp
        except Exception as e:
            print(f"[error] /search-drugs failed: {e}", flush=True)
            return jsonify({"status": "error", "message": "Internal server error"}), 500

    @app.route("/check-interactions", methods=["POST", "OPTIONS"])
    def check_interactions_endpoint():
        if request.method == "OPTIONS":
            return "", 204
        payload = request.get_json(silent=True)
        if payload is None:
            return jsonify({"status": "error", "message": "Request body must be valid JSON"}), 400
        try:
            resp = jsonify(check_interactions_v2(payload))
            resp.headers["Cache-Control"] = "no-store"
            return resp
        except ValueError as e:
            return jsonify({"status": "error", "message": str(e)}), 400
        except Exception as e:
            print(f"[error] /check-interactions failed: {e}", flush=True)
            return jsonify({"status": "error", "message": "Internal server error"}), 500


class _LocalHandler(BaseHTTPRequestHandler):
    def _send_common_headers(self, cache_control="no-store"):
        allowed = _allowed_origin(self.headers.get("Origin"))
        if allowed:
            self.send_header("Access-Control-Allow-Origin", allowed)
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Vary", "Origin")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Cache-Control", cache_control)

    def _send_json(self, code, data, cache_control="no-store"):
        body = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self._send_common_headers(cache_control=cache_control)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self._send_common_headers()
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/health"):
            return self._send_json(200, {"service": "The Generalist v2 API", **health_v2()}, cache_control="no-cache")
        if parsed.path == "/search-drugs":
            qs = parse_qs(parsed.query)
            q = qs.get("q", [""])[0]
            try:
                limit = int(qs.get("limit", ["10"])[0])
            except ValueError:
                limit = 10
            return self._send_json(200, search_drugs_v2(q, limit=limit), cache_control="public, max-age=300")
        self._send_json(404, {"status": "error", "message": "Not found"})

    def do_POST(self):
        if urlparse(self.path).path != "/check-interactions":
            return self._send_json(404, {"status": "error", "message": "Not found"})
        try:
            length = int(self.headers.get("Content-Length", 0))
        except ValueError:
            return self._send_json(400, {"status": "error", "message": "Invalid Content-Length"})
        if length < 0 or length > MAX_BODY_BYTES:
            return self._send_json(413, {"status": "error", "message": "Request body too large"})
        try:
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            return self._send_json(400, {"status": "error", "message": "Request body must be valid JSON"})
        try:
            return self._send_json(200, check_interactions_v2(payload))
        except ValueError as e:
            return self._send_json(400, {"status": "error", "message": str(e)})
        except Exception as e:
            print(f"[error] /check-interactions failed: {e}", flush=True)
            return self._send_json(500, {"status": "error", "message": "Internal server error"})


if __name__ == "__main__":
    _reassemble_db_if_needed()
    port = int(os.environ.get("PORT", 5050))
    host = "0.0.0.0" if "PORT" in os.environ else "127.0.0.1"
    if app is not None:
        app.run(host=host, port=port, debug=False)
    else:
        print(f"Serving generalist_clean.db on http://{host}:{port} (stdlib HTTP server)")
        ThreadingHTTPServer((host, port), _LocalHandler).serve_forever()
