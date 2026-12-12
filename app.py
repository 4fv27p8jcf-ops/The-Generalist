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

app = Flask(__name__) if Flask else None
_CACHE_LOCK = threading.Lock()
_STATIC_CACHE = None


def _reassemble_db_if_needed():
    """If generalist_clean.db isn't present, reassemble generalist_db_part_*.bin chunks."""
    if os.path.exists(DB_PATH):
        return
    parts = sorted(glob.glob(os.path.join(BASE_DIR, "generalist_db_part_*.bin")))
    if not parts:
        raise FileNotFoundError("Neither generalist_clean.db nor generalist_db_part_*.bin found")
    tmp_path = DB_PATH + ".tmp"
    with open(tmp_path, "wb") as out:
        for part in parts:
            with open(part, "rb") as f:
                while True:
                    chunk = f.read(1024 * 1024)
                    if not chunk:
                        break
                    out.write(chunk)
    os.replace(tmp_path, DB_PATH)
    print(f"[startup] Reassembled {len(parts)} parts into {DB_PATH}", flush=True)


def get_conn():
    _reassemble_db_if_needed()
    return sqlite3.connect(DB_PATH)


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

        _STATIC_CACHE = {
            "salt_classes": _load_salt_classes(conn),
            "food_by_salt": _load_tags_by_salt(conn, "food"),
            "lifestyle_by_salt": _load_tags_by_salt(conn, "lifestyle"),
            "ddi_index": ddi_index,
            "banned_map": banned_map,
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
    q = (query or "").strip().lower()
    if len(q) < 2:
        return {"results": []}

    conn = get_conn()
    cur = conn.cursor()
    cache = _get_static_cache(conn)
    salt_classes = cache["salt_classes"]
    food_by_salt = cache["food_by_salt"]
    lifestyle_by_salt = cache["lifestyle_by_salt"]

    rows = []
    seen_ids = set()

    for bid, name, route in cur.execute(
        "SELECT brand_id, name, route FROM brands WHERE active=1 AND name_lower LIKE ? LIMIT ?",
        (q + "%", limit),
    ).fetchall():
        if bid not in seen_ids:
            rows.append((bid, name, route))
            seen_ids.add(bid)

    if len(rows) < limit:
        for bid, name, route in cur.execute(
            "SELECT brand_id, name, route FROM brands WHERE active=1 AND name_lower LIKE ? LIMIT ?",
            ("%" + q + "%", limit * 3),
        ).fetchall():
            if bid not in seen_ids:
                rows.append((bid, name, route))
                seen_ids.add(bid)
                if len(rows) >= limit:
                    break

    if len(rows) < limit:
        # Resolve alias first if user searched 'thyroxine' or 'acetaminophen'
        alias_row = cur.execute("SELECT salt_id FROM salt_aliases WHERE alias=?", (q,)).fetchone()
        salt_q = alias_row[0] if alias_row else q
        cand_ids = [
            r[0] for r in cur.execute(
                "SELECT DISTINCT brand_id FROM brand_ingredients WHERE salt_id LIKE ? LIMIT ?",
                ("%" + salt_q + "%", limit * 3),
            ).fetchall()
            if r[0] not in seen_ids
        ]
        if cand_ids:
            ph = ",".join("?" * len(cand_ids))
            for bid, name, route in cur.execute(
                f"SELECT brand_id, name, route FROM brands WHERE active=1 AND brand_id IN ({ph})",
                cand_ids,
            ).fetchall():
                if bid not in seen_ids:
                    rows.append((bid, name, route))
                    seen_ids.add(bid)
                    if len(rows) >= limit:
                        break

    if len(rows) < 3:
        all_rows = cur.execute(
            "SELECT brand_id, name, name_lower, route FROM brands WHERE active=1 AND substr(name_lower,1,1)=?",
            (q[0],),
        ).fetchall()
        scored = []
        for bid, name, nl, route in all_rows:
            if bid in seen_ids:
                continue
            ratio = difflib.SequenceMatcher(None, q, nl[:len(q) + 3]).ratio()
            if ratio >= 0.6:
                scored.append((ratio, bid, name, route))
        scored.sort(key=lambda x: -x[0])
        for _, bid, name, route in scored[:limit]:
            rows.append((bid, name, route))
            seen_ids.add(bid)
            if len(rows) >= limit:
                break

    out = []
    for bid, name, route in rows[:limit]:
        ings = cur.execute(
            "SELECT salt_id, strength_val, strength_unit, strength_source FROM brand_ingredients WHERE brand_id=?",
            (bid,),
        ).fetchall()
        salts = []
        strengths = []
        for sid, val, unit, src in ings:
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

    conn.close()
    return {"results": out}


def _keys_for_salt(sid, salt_classes):
    return [sid] + [f"class:{c}" for c in salt_classes.get(sid, [])]


def check_interactions_v2(payload):
    all_drug_ids = payload.get("ongoing_medications", []) + payload.get("new_prescriptions", [])
    route_overrides = payload.get("route_overrides", {})
    strength_overrides = payload.get("strength_overrides") or {}
    freq_by_id = payload.get("frequencies", {})
    slots_by_id = payload.get("slots", {})
    patient_obj = payload.get("patient") or {}
    is_pregnant = bool(payload.get("pregnant") or patient_obj.get("pregnant"))
    raw_age = patient_obj.get("age", payload.get("age"))
    try:
        patient_age = int(raw_age) if raw_age not in (None, "") else None
    except (TypeError, ValueError):
        patient_age = None
    symptoms_input = [str(s).strip() for s in (payload.get("symptoms") or []) if str(s).strip()]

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

    for drug_id in all_drug_ids:
        brow = cur.execute("SELECT name, route FROM brands WHERE brand_id=?", (drug_id,)).fetchone()
        if brow is None:
            unknown_drugs.append(drug_id)
            continue
        brand_name, brand_route = brow
        route = route_overrides.get(drug_id, brand_route)
        ings = cur.execute(
            "SELECT salt_id, strength_val, strength_unit FROM brand_ingredients WHERE brand_id=?",
            (drug_id,),
        ).fetchall()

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
        ph_s = ",".join("?" * len(salts_in_db))
        rx_rows = cur.execute(
            f"SELECT salt_id, epc_json FROM salt_rxclasses WHERE salt_id IN ({ph_s})",
            salts_in_db,
        ).fetchall()
        epc_map = {sid: json.loads(ej or "[]") for sid, ej in rx_rows}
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
    raw_diet = {str(f).strip().lower() for f in payload.get("diet", []) if f}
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
    for sid, info in daily_mg_totals.items():
        md = cur.execute(
            "SELECT adult_max_val, adult_max_unit, elderly_max_val, elderly_max_unit, status FROM max_doses WHERE salt_id=?",
            (sid,),
        ).fetchone()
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
    lifestyle_input = {str(x).strip().lower() for x in (payload.get("lifestyle") or []) if x} | diet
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
    if is_pregnant:
        for sid, sources in salt_sources.items():
            row = cur.execute(
                "SELECT pregnancy_note, lactation_note, pregnancy_flag, lactation_flag FROM salt_clinical_notes WHERE salt_id=?",
                (sid,),
            ).fetchone()
            if row and (row[2] or row[3]):
                pregnancy_lactation_notes.append({
                    "salt": sid,
                    "brands_involved": sources,
                    "pregnancy_flag": row[2],
                    "lactation_flag": row[3],
                    "pregnancy_note": row[0],
                    "lactation_note": row[1],
                })

    # 9. Jan Aushadhi affordable generic alternatives (matching exact canonical salt combo)
    jan_aushadhi_alternatives = []
    seen_ja_salts = set()
    for did, bname, _, bsalts in resolved_brands:
        skey = json.dumps(bsalts)
        if skey in seen_ja_salts:
            continue
        seen_ja_salts.add(skey)
        ja_hits = cur.execute(
            "SELECT drug_code, generic_name, unit_size, mrp FROM jan_aushadhi_catalog WHERE salts_json=? LIMIT 3",
            (skey,),
        ).fetchall()
        if ja_hits:
            jan_aushadhi_alternatives.append({
                "for_brand": bname,
                "salts": bsalts,
                "options": [
                    {"drug_code": r[0], "generic_name": r[1], "unit_size": r[2], "mrp": r[3]}
                    for r in ja_hits
                ],
            })

    # 10. Age >= 65 FDA geriatric cautions (from salt_clinical_notes.geriatric_note)
    geriatric_notes = []
    if patient_age is not None and patient_age >= 65:
        for sid, sources in salt_sources.items():
            row = cur.execute(
                "SELECT geriatric_note FROM salt_clinical_notes WHERE salt_id=?",
                (sid,),
            ).fetchone()
            raw_gn = (row[0] if row else "") or ""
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

    conn.close()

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


def health_v2():
    conn = get_conn()
    cache = _get_static_cache(conn)
    counts = {
        "brands": conn.execute("SELECT COUNT(*) FROM brands").fetchone()[0],
        "salts": conn.execute("SELECT COUNT(*) FROM salts").fetchone()[0],
        "ddi_rules": conn.execute("SELECT COUNT(*) FROM ddi_rules").fetchone()[0],
        "practical_ddi_rules": len(cache["ddi_index"]),
        "food_lifestyle_rules": conn.execute("SELECT COUNT(*) FROM food_lifestyle_rules").fetchone()[0],
    }
    conn.close()
    return {"status": "ok", "db": "generalist_clean.db", **counts}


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
    def add_cors_headers(response):
        origin = request.headers.get("Origin", "*")
        response.headers["Access-Control-Allow-Origin"] = origin
        response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        response.headers["Access-Control-Allow-Headers"] = "Content-Type"
        response.headers["Access-Control-Allow-Credentials"] = "true"
        response.headers["Vary"] = "Origin"
        return response

    @app.route("/", methods=["GET"])
    def root_endpoint():
        return jsonify({"service": "The Generalist v2 API", **health_v2()})

    @app.route("/health", methods=["GET"])
    def health_endpoint():
        return jsonify(health_v2())

    @app.route("/search-drugs", methods=["GET", "OPTIONS"])
    def search_drugs_endpoint():
        if request.method == "OPTIONS":
            return "", 204
        q = request.args.get("q", "")
        limit = request.args.get("limit", 10, type=int)
        try:
            return jsonify(search_drugs_v2(q, limit=limit))
        except Exception as e:
            return jsonify({"status": "error", "message": str(e)}), 500

    @app.route("/check-interactions", methods=["POST", "OPTIONS"])
    def check_interactions_endpoint():
        if request.method == "OPTIONS":
            return "", 204
        payload = request.get_json(silent=True)
        if payload is None:
            return jsonify({"status": "error", "message": "Request body must be valid JSON"}), 400
        try:
            return jsonify(check_interactions_v2(payload))
        except Exception as e:
            return jsonify({"status": "error", "message": str(e)}), 500


class _LocalHandler(BaseHTTPRequestHandler):
    def _send_json(self, code, data):
        body = json.dumps(data).encode("utf-8")
        origin = self.headers.get("Origin", "*")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", origin)
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Credentials", "true")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        origin = self.headers.get("Origin", "*")
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", origin)
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Credentials", "true")
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/health"):
            return self._send_json(200, {"service": "The Generalist v2 API", **health_v2()})
        if parsed.path == "/search-drugs":
            qs = parse_qs(parsed.query)
            q = qs.get("q", [""])[0]
            try:
                limit = int(qs.get("limit", ["10"])[0])
            except ValueError:
                limit = 10
            return self._send_json(200, search_drugs_v2(q, limit=limit))
        self._send_json(404, {"status": "error", "message": "Not found"})

    def do_POST(self):
        if urlparse(self.path).path != "/check-interactions":
            return self._send_json(404, {"status": "error", "message": "Not found"})
        length = int(self.headers.get("Content-Length", 0))
        try:
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            return self._send_json(400, {"status": "error", "message": "Request body must be valid JSON"})
        return self._send_json(200, check_interactions_v2(payload))


if __name__ == "__main__":
    _reassemble_db_if_needed()
    port = int(os.environ.get("PORT", 5050))
    host = "0.0.0.0" if "PORT" in os.environ else "127.0.0.1"
    if app is not None:
        app.run(host=host, port=port, debug=False)
    else:
        print(f"Serving generalist_clean.db on http://{host}:{port} (stdlib HTTP server)")
        ThreadingHTTPServer((host, port), _LocalHandler).serve_forever()
