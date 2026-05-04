"""Stan.ai Competitive Intelligence Data Fetcher.

Queries Databricks (Gong data in is_prod.gongio) for Stan.ai mentions
in sales and CS calls. Enriches with CRM context from call_context_integration.
Outputs a single JSON payload to data/stan-intel.json.

Usage:
    python stan-dashboard/fetch-stan-data.py
    python stan-dashboard/fetch-stan-data.py --months 6
"""

import json
import os
import re
import sys
from datetime import datetime, timedelta

# Allow imports from project root (for databricks_sdk_utils)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'mcp-databricks-server'))

from databricks_sdk_utils import execute_databricks_sql

ROOT = os.path.dirname(__file__)
CONFIG_PATH = os.path.join(ROOT, 'stan-config.json')
OUTPUT_PATH = os.path.join(ROOT, 'data', 'stan-intel.json')


def load_config():
    with open(CONFIG_PATH, 'r') as f:
        return json.load(f)


def safe_query(label, sql):
    """Run a Databricks SQL query, returning None on error instead of crashing."""
    try:
        print(f'  Querying: {label}...')
        result = execute_databricks_sql(sql, wait_timeout='120s')
        if result.get('status') == 'success':
            print(f'    -> {result.get("row_count", 0)} rows')
            return result.get('data', [])
        else:
            print(f'    WARN: {label} failed: {result.get("error", "unknown")}')
            return None
    except Exception as e:
        print(f'    WARN: {label} failed: {e}')
        return None


def fqn(config, table_key):
    """Build fully-qualified table name from config."""
    s = config['schema']
    return f"{s['catalog']}.{s['schema']}.{s['tables'][table_key]}"


def build_search_clause(config, column='t.sentence'):
    """Build SQL WHERE clause for Stan.ai keyword matching on transcript sentence column."""
    terms = config['search_terms']
    conditions = [f"LOWER({column}) LIKE '%{t.lower()}%'" for t in terms]
    return ' OR '.join(conditions)


def chunk_ids(ids, chunk_size=400):
    """Split a list of IDs into chunks to avoid SQL IN clause limits."""
    ids_list = list(ids)
    for i in range(0, len(ids_list), chunk_size):
        yield ids_list[i:i + chunk_size]


# ── Query 1: Find call_ids with Stan mentions in transcripts (PRIMARY) ───────

def fetch_stan_call_ids(config, start_date):
    """Find distinct call_ids where transcript sentences mention Stan.ai."""
    table = fqn(config, 'transcripts')
    search = build_search_clause(config, 'LOWER(t.sentence)')

    sql = f"""
    SELECT DISTINCT t.call_id
    FROM {table} t
    WHERE ({search})
      AND t._fivetran_deleted = false
    """
    return safe_query('stan_call_ids', sql)


# ── Query 2: Call metadata for matched calls ─────────────────────────────────

def fetch_call_metadata(config, call_ids, start_date):
    """Get call metadata for Stan-mentioning calls."""
    if not call_ids:
        return []
    table = fqn(config, 'calls')
    all_rows = []
    for chunk in chunk_ids(call_ids):
        ids_str = ','.join(f"'{cid}'" for cid in chunk)
        sql = f"""
        SELECT c.id, c.title, c.started, c.duration, c.url, c.direction,
               c.purpose, c.call_outcome_name, c.call_outcome_category
        FROM {table} c
        WHERE c.id IN ({ids_str})
          AND c._fivetran_deleted = false
          AND c.started >= '{start_date}'
        """
        rows = safe_query(f'call_metadata (chunk {len(chunk)})', sql)
        if rows:
            all_rows.extend(rows)
    return all_rows


# ── Query 3: CRM context (Account + Opportunity data) ───────────────────────

def fetch_crm_context(config, call_ids):
    """Get CRM context (account name, deal stage, ARR, segment) from call_context_integration."""
    if not call_ids:
        return []
    table = fqn(config, 'call_context')
    crm_fields = config.get('crm_fields', [
        'Name', 'dealname', 'StageName', 'arr', 'hoai_voice_arr', 'segment', 'pipeline', 'closedate'
    ])
    fields_str = ','.join(f"'{f}'" for f in crm_fields)
    all_rows = []
    for chunk in chunk_ids(call_ids):
        ids_str = ','.join(f"'{cid}'" for cid in chunk)
        sql = f"""
        SELECT cci.call_id, cci.name, cci.value, cci.object_type
        FROM {table} cci
        WHERE cci.call_id IN ({ids_str})
          AND cci.name IN ({fields_str})
          AND cci._fivetran_deleted = false
        """
        rows = safe_query(f'crm_context (chunk {len(chunk)})', sql)
        if rows:
            all_rows.extend(rows)
    return all_rows


# ── Query 4: Full transcript sentences for snippet extraction ────────────────

def fetch_transcripts(config, call_ids):
    """Get full transcript rows for matched calls (for snippet extraction)."""
    if not call_ids:
        return []
    table = fqn(config, 'transcripts')
    all_rows = []
    for chunk in chunk_ids(call_ids):
        ids_str = ','.join(f"'{cid}'" for cid in chunk)
        sql = f"""
        SELECT t.call_id, t.sentence, t.speaker_id, t.topic, t.index
        FROM {table} t
        WHERE t.call_id IN ({ids_str})
          AND t._fivetran_deleted = false
        ORDER BY t.call_id, t.index
        """
        rows = safe_query(f'transcripts (chunk {len(chunk)})', sql)
        if rows:
            all_rows.extend(rows)
    return all_rows


# ── Query 5: Call participants ────────────────────────────────────────────────

def fetch_participants(config, call_ids):
    """Get participants for matched calls."""
    if not call_ids:
        return []
    table = fqn(config, 'call_participants')
    all_rows = []
    for chunk in chunk_ids(call_ids):
        ids_str = ','.join(f"'{cid}'" for cid in chunk)
        sql = f"""
        SELECT cp.call_id, cp.name, cp.email_address, cp.affiliation, cp.title, cp.speaker_id
        FROM {table} cp
        WHERE cp.call_id IN ({ids_str})
          AND cp._fivetran_deleted = false
        """
        rows = safe_query(f'participants (chunk {len(chunk)})', sql)
        if rows:
            all_rows.extend(rows)
    return all_rows


# ── Processing functions ─────────────────────────────────────────────────────

def parse_transcript_sentences(sentence_json):
    """Parse the JSON array of {start, end, text} into plain text segments.

    The transcript.sentence column stores a JSON-encoded array like:
      [{"start": 1.2, "end": 3.4, "text": "Hello"}, ...]
    Returns a list of text strings.
    """
    if not sentence_json:
        return []
    try:
        segments = json.loads(sentence_json)
        if isinstance(segments, list):
            return [seg['text'] for seg in segments if isinstance(seg, dict) and seg.get('text')]
        # Fallback: if it's already a plain string
        return [sentence_json]
    except (json.JSONDecodeError, TypeError):
        # If it's plain text (not JSON), treat as single segment
        if isinstance(sentence_json, str) and sentence_json.strip():
            return [sentence_json]
        return []


def build_transcript_text(transcript_rows):
    """Build full transcript text from ordered transcript rows.

    Each row has a sentence column (JSON array). We flatten all segments
    into a single text string and also return a list of all segments
    for positional snippet extraction.
    """
    all_segments = []
    for row in transcript_rows:
        segments = parse_transcript_sentences(row.get('sentence'))
        all_segments.extend(segments)
    return all_segments


def extract_snippets(segments, config):
    """Extract context snippets around Stan.ai mentions from transcript segments.

    segments: list of plain text strings (one per speech segment)
    Returns list of {mention_term, snippet, position} dicts.
    """
    if not segments:
        return []

    search_terms = config['search_terms']
    window = config.get('context_window', {})
    n_before = window.get('sentences_before', 3)
    n_after = window.get('sentences_after', 3)

    snippets = []
    seen_positions = set()

    for term in search_terms:
        pattern = re.compile(re.escape(term), re.IGNORECASE)
        for i, segment in enumerate(segments):
            if pattern.search(segment):
                if i in seen_positions:
                    continue
                seen_positions.add(i)

                start = max(0, i - n_before)
                end = min(len(segments), i + n_after + 1)
                snippet_text = ' '.join(segments[start:end])

                snippets.append({
                    'mention_term': term,
                    'snippet': snippet_text[:1500],  # cap length
                    'position': round(i / max(len(segments), 1), 2)
                })

    return snippets


def classify_sentiment(snippets, config):
    """Classify overall sentiment toward Stan.ai from snippets."""
    if not snippets:
        return 'neutral'

    keywords = config.get('sentiment_keywords', {})
    pos_words = keywords.get('positive_toward_stan', [])
    neg_words = keywords.get('negative_toward_stan', [])

    combined = ' '.join(s['snippet'].lower() for s in snippets)

    pos_score = sum(1 for word in pos_words if word.lower() in combined)
    neg_score = sum(1 for word in neg_words if word.lower() in combined)

    if neg_score > pos_score:
        return 'negative'
    elif pos_score > neg_score:
        return 'positive'
    return 'neutral'


def classify_themes(snippets, config):
    """Classify which competitive themes appear in snippets."""
    if not snippets:
        return []

    theme_keywords = config.get('theme_keywords', {})
    combined = ' '.join(s['snippet'].lower() for s in snippets)
    themes = []

    for theme, words in theme_keywords.items():
        for word in words:
            if word.lower() in combined:
                themes.append(theme)
                break

    return themes


def resolve_company_from_crm(crm_rows):
    """Get account name from call_context_integration CRM data."""
    for row in (crm_rows or []):
        if row.get('name') == 'Name' and row.get('object_type') == 'Account':
            return row.get('value', 'Unknown')
    return 'Unknown'


def resolve_company_from_participants(participant_rows):
    """Fallback: determine external company from participant affiliation."""
    for p in (participant_rows or []):
        affiliation = (p.get('affiliation') or '').lower()
        name = p.get('name') or ''
        title = p.get('title') or ''
        email = p.get('email_address') or ''
        # Skip Vantaca/HOAi internal participants
        if 'vantaca' in email.lower() or 'hoai' in email.lower():
            continue
        if affiliation == 'external' and name:
            # Try to infer company from email domain
            if '@' in email:
                domain = email.split('@')[1].split('.')[0]
                if domain not in ('gmail', 'yahoo', 'hotmail', 'outlook', 'aol'):
                    return domain.title()
    return None


def extract_deal_data(crm_rows):
    """Extract deal stage, ARR, segment, close date from CRM context."""
    deal = {}
    for row in (crm_rows or []):
        obj_type = row.get('object_type', '')
        name = row.get('name', '')
        value = row.get('value')
        if obj_type == 'Opportunity' or obj_type == 'Deal':
            if name == 'StageName':
                deal['stage'] = value
            elif name == 'arr':
                try:
                    deal['arr'] = float(value) if value else None
                except (ValueError, TypeError):
                    deal['arr'] = None
            elif name == 'hoai_voice_arr':
                try:
                    deal['hoai_arr'] = float(value) if value else None
                except (ValueError, TypeError):
                    deal['hoai_arr'] = None
            elif name == 'segment':
                deal['segment'] = value
            elif name == 'dealname':
                deal['deal_name'] = value
            elif name == 'closedate':
                deal['close_date'] = value
            elif name == 'pipeline':
                deal['pipeline'] = value
        elif obj_type == 'Account':
            if name == 'segment':
                deal.setdefault('segment', value)
    return deal


def classify_deal_outcome(stage, config):
    """Map a CRM deal stage to won/lost/open."""
    if not stage:
        return 'unknown'
    stage_lower = stage.lower().strip()
    outcomes = config.get('deal_outcomes', {})
    for outcome, keywords in outcomes.items():
        for kw in keywords:
            if kw.lower() in stage_lower:
                return outcome
    return 'open'


def build_company_profiles(calls, config):
    """Aggregate calls into per-company profiles with CRM enrichment."""
    profiles = {}

    for call in calls:
        company = call.get('company', 'Unknown')
        if company not in profiles:
            profiles[company] = {
                'company': company,
                'mention_count': 0,
                'calls': [],
                'sentiments': [],
                'themes_flat': [],
                'snippets': [],
                'deals': [],
                'segment': None,
                'total_arr': None
            }

        p = profiles[company]
        p['mention_count'] += 1
        p['calls'].append({
            'call_id': call.get('call_id'),
            'call_title': call.get('call_title'),
            'call_date': call.get('call_date'),
            'gong_url': call.get('gong_url'),
            'direction': call.get('direction'),
            'purpose': call.get('purpose'),
            'sentiment': call.get('sentiment'),
            'themes': call.get('themes'),
            'snippet_count': len(call.get('snippets', [])),
            'call_outcome': call.get('call_outcome_name'),
            'deal_stage': call.get('deal', {}).get('stage')
        })
        p['sentiments'].append(call.get('sentiment', 'neutral'))
        p['themes_flat'].extend(call.get('themes', []))
        p['snippets'].extend(call.get('snippets', [])[:3])

        # Collect deal data
        deal = call.get('deal', {})
        if deal:
            p['deals'].append(deal)
            if deal.get('segment') and not p['segment']:
                p['segment'] = deal['segment']
            if deal.get('arr') and (p['total_arr'] is None or deal['arr'] > p['total_arr']):
                p['total_arr'] = deal['arr']

    # Finalize profiles
    result = []
    min_mentions = config.get('min_mentions_for_profile', 1)

    for company, p in profiles.items():
        if p['mention_count'] < min_mentions:
            continue

        dates = [c['call_date'] for c in p['calls'] if c.get('call_date')]
        dates_sorted = sorted(dates) if dates else []

        sentiment_counts = {}
        for s in p['sentiments']:
            sentiment_counts[s] = sentiment_counts.get(s, 0) + 1

        theme_counts = {}
        for t in p['themes_flat']:
            theme_counts[t] = theme_counts.get(t, 0) + 1

        # Determine deal outcome from most recent deal stage
        deal_stages = [d.get('stage') for d in p['deals'] if d.get('stage')]
        deal_outcome = classify_deal_outcome(deal_stages[-1] if deal_stages else None, config)

        result.append({
            'company': company,
            'mention_count': p['mention_count'],
            'first_mention': dates_sorted[0] if dates_sorted else None,
            'last_mention': dates_sorted[-1] if dates_sorted else None,
            'sentiment_breakdown': sentiment_counts,
            'primary_sentiment': max(sentiment_counts, key=sentiment_counts.get) if sentiment_counts else 'neutral',
            'themes': theme_counts,
            'top_theme': max(theme_counts, key=theme_counts.get) if theme_counts else None,
            'calls': sorted(p['calls'], key=lambda c: c.get('call_date') or '', reverse=True),
            'snippets': p['snippets'][:10],
            'segment': p['segment'],
            'arr': p['total_arr'],
            'deal_outcome': deal_outcome,
            'deal_stage': deal_stages[-1] if deal_stages else None
        })

    return sorted(result, key=lambda p: p['mention_count'], reverse=True)


def compute_summary_kpis(calls, profiles):
    """Compute top-level summary metrics."""
    if not calls:
        return {
            'total_mentions': 0,
            'unique_companies': 0,
            'total_calls': 0,
            'sentiment_breakdown': {},
            'theme_frequency': {},
            'monthly_trend': [],
            'detection_method': {'keyword': 0}
        }

    sentiment_counts = {}
    for c in calls:
        s = c.get('sentiment', 'neutral')
        sentiment_counts[s] = sentiment_counts.get(s, 0) + 1

    theme_counts = {}
    for c in calls:
        for t in c.get('themes', []):
            theme_counts[t] = theme_counts.get(t, 0) + 1

    monthly = {}
    for c in calls:
        date_str = c.get('call_date', '')
        if date_str:
            month = date_str[:7]
            monthly[month] = monthly.get(month, 0) + 1

    monthly_trend = [{'month': m, 'count': cnt} for m, cnt in sorted(monthly.items())]

    return {
        'total_mentions': len(calls),
        'unique_companies': len(set(c.get('company', 'Unknown') for c in calls)),
        'total_calls': len(calls),
        'sentiment_breakdown': sentiment_counts,
        'theme_frequency': theme_counts,
        'monthly_trend': monthly_trend,
        'detection_method': {'keyword': len(calls)}
    }


def compute_win_loss(profiles, config):
    """Compute win/loss analysis from company profiles with real CRM deal stages."""
    wins = []
    losses = []
    open_deals = []
    unknown = 0

    for p in profiles:
        entry = {
            'company': p['company'],
            'mention_count': p['mention_count'],
            'last_mention': p.get('last_mention'),
            'primary_sentiment': p.get('primary_sentiment'),
            'deal_stage': p.get('deal_stage'),
            'segment': p.get('segment'),
            'arr': p.get('arr')
        }
        outcome = p.get('deal_outcome', 'unknown')
        if outcome == 'won':
            wins.append(entry)
        elif outcome == 'lost':
            losses.append(entry)
        elif outcome == 'open':
            open_deals.append(entry)
        else:
            unknown += 1

    total_decided = len(wins) + len(losses)
    win_rate = (len(wins) / total_decided * 100) if total_decided > 0 else None

    return {
        'wins': wins,
        'losses': losses,
        'open': open_deals,
        'unknown': unknown,
        'win_rate': win_rate,
        'total_decided': total_decided
    }


# ── Main pipeline ────────────────────────────────────────────────────────────

def main():
    import argparse
    parser = argparse.ArgumentParser(description='Fetch Stan.ai competitive intel from Gong/Databricks')
    parser.add_argument('--months', type=int, default=None, help='Lookback months (default: from config)')
    args = parser.parse_args()

    print('[fetch-stan-data] Starting...')
    config = load_config()
    months = args.months or config.get('lookback_months', 12)
    start_date = (datetime.now() - timedelta(days=months * 30)).strftime('%Y-%m-%d')
    print(f'  Lookback: {months} months (since {start_date})')

    # ── Phase 1: Find calls with Stan mentions ──────────────────────────────
    id_rows = fetch_stan_call_ids(config, start_date) or []
    all_call_ids = set(r['call_id'] for r in id_rows if r.get('call_id'))

    print(f'  Calls with Stan mentions: {len(all_call_ids)}')

    if not all_call_ids:
        print('  No Stan.ai mentions found. Writing empty payload.')
        payload = {
            'generated_at': datetime.now().isoformat(),
            'start_date': start_date,
            'summary': compute_summary_kpis([], []),
            'company_profiles': [],
            'all_calls': [],
            'win_loss': compute_win_loss([], config),
            'config': {
                'search_terms': config['search_terms'],
                'theme_labels': {k: k.replace('_', ' ').title() for k in config.get('theme_keywords', {}).keys()}
            }
        }
        os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
        with open(OUTPUT_PATH, 'w') as f:
            json.dump(payload, f, indent=2, default=str)
        print(f'  Output: {OUTPUT_PATH}')
        return

    # ── Phase 2: Fetch enrichment data ──────────────────────────────────────
    call_meta_rows = fetch_call_metadata(config, list(all_call_ids), start_date) or []
    crm_rows = fetch_crm_context(config, list(all_call_ids)) or []
    transcript_rows = fetch_transcripts(config, list(all_call_ids)) or []
    participant_rows = fetch_participants(config, list(all_call_ids)) or []

    # Filter to calls that exist in metadata (applies date filter)
    valid_call_ids = set(r['id'] for r in call_meta_rows if r.get('id'))
    print(f'  Valid calls after date filter: {len(valid_call_ids)}')

    # Build lookups
    meta_by_call = {}
    for r in call_meta_rows:
        meta_by_call[r['id']] = r

    crm_by_call = {}
    for r in crm_rows:
        cid = r.get('call_id')
        if cid:
            crm_by_call.setdefault(cid, []).append(r)

    transcripts_by_call = {}
    for r in transcript_rows:
        cid = r.get('call_id')
        if cid:
            transcripts_by_call.setdefault(cid, []).append(r)

    participants_by_call = {}
    for r in participant_rows:
        cid = r.get('call_id')
        if cid:
            participants_by_call.setdefault(cid, []).append(r)

    # ── Phase 3: Process into unified call records ──────────────────────────
    processed_calls = []

    for cid in valid_call_ids:
        meta = meta_by_call.get(cid, {})
        crm = crm_by_call.get(cid, [])
        t_rows = transcripts_by_call.get(cid, [])
        parts = participants_by_call.get(cid, [])

        # Build transcript segments and extract snippets
        segments = build_transcript_text(t_rows)
        snippets = extract_snippets(segments, config)
        sentiment = classify_sentiment(snippets, config)
        themes = classify_themes(snippets, config)

        # Resolve company: CRM first, participant fallback
        company = resolve_company_from_crm(crm)
        if company == 'Unknown':
            fallback = resolve_company_from_participants(parts)
            if fallback:
                company = fallback

        # Extract deal data from CRM context
        deal = extract_deal_data(crm)

        processed_calls.append({
            'call_id': cid,
            'call_title': meta.get('title'),
            'call_date': meta.get('started'),
            'duration_seconds': meta.get('duration'),
            'gong_url': meta.get('url'),
            'direction': meta.get('direction'),
            'purpose': meta.get('purpose'),
            'call_outcome_name': meta.get('call_outcome_name'),
            'call_outcome_category': meta.get('call_outcome_category'),
            'company': company,
            'deal': deal,
            'snippets': snippets,
            'sentiment': sentiment,
            'themes': themes,
            'detection_method': 'keyword'
        })

    print(f'  Processed calls: {len(processed_calls)}')

    # ── Phase 4: Aggregate ──────────────────────────────────────────────────
    profiles = build_company_profiles(processed_calls, config)
    summary = compute_summary_kpis(processed_calls, profiles)
    win_loss = compute_win_loss(profiles, config)

    payload = {
        'generated_at': datetime.now().isoformat(),
        'start_date': start_date,
        'lookback_months': months,
        'summary': summary,
        'company_profiles': profiles,
        'all_calls': sorted(processed_calls, key=lambda c: c.get('call_date') or '', reverse=True),
        'win_loss': win_loss,
        'config': {
            'search_terms': config['search_terms'],
            'theme_labels': {k: k.replace('_', ' ').title() for k in config.get('theme_keywords', {}).keys()}
        }
    }

    # ── Write output ─────────────────────────────────────────────────────────
    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
    with open(OUTPUT_PATH, 'w') as f:
        json.dump(payload, f, indent=2, default=str)

    size_kb = os.path.getsize(OUTPUT_PATH) / 1024
    print(f'  Output: {OUTPUT_PATH} ({size_kb:.1f} KB)')
    print(f'  Summary: {summary["total_mentions"]} mentions across {summary["unique_companies"]} companies')
    print(f'  Profiles: {len(profiles)}')
    if win_loss.get('win_rate') is not None:
        print(f'  Win rate: {win_loss["win_rate"]:.1f}% ({len(win_loss["wins"])}W / {len(win_loss["losses"])}L)')
    print('  Done.')


if __name__ == '__main__':
    main()
