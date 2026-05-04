"""Bootstrap script: Assemble stan-intel.json from pre-fetched MCP query results.

When Databricks credentials aren't available locally (the VantacaDatabricks MCP
handles auth remotely), use this script to process raw query results saved as
JSON files in data/_raw/.

Usage:
    1. Run queries via MCP (Claude Code) and save results to data/_raw/
    2. python stan-dashboard/fetch-stan-via-mcp.py

This script imports processing functions from fetch-stan-data.py.
"""

import json
import os
import sys
from datetime import datetime

ROOT = os.path.dirname(__file__)
RAW_DIR = os.path.join(ROOT, 'data', '_raw')
OUTPUT_PATH = os.path.join(ROOT, 'data', 'stan-intel.json')
CONFIG_PATH = os.path.join(ROOT, 'stan-config.json')

# Import processing functions from the main fetcher
sys.path.insert(0, ROOT)

# We can't import from fetch-stan-data.py directly due to the databricks import at module level.
# Instead, inline the processing functions we need.
# (The real fix is adding Databricks credentials to .env so fetch-stan-data.py works.)


def load_config():
    with open(CONFIG_PATH, 'r') as f:
        return json.load(f)


def load_raw(filename):
    path = os.path.join(RAW_DIR, filename)
    if not os.path.exists(path):
        print(f'  WARN: {path} not found, skipping')
        return []
    with open(path, 'r') as f:
        return json.load(f)


def main():
    print('[fetch-stan-via-mcp] Assembling from pre-fetched MCP results...')
    config = load_config()

    # Load raw query results
    call_meta = load_raw('call_metadata.json')
    crm_context = load_raw('crm_context.json')
    participants = load_raw('participants.json')

    # Transcript loading: prefer filtered Stan-mention rows, fall back to full transcripts
    transcripts = load_raw('transcripts_stan_mentions.json')
    if not transcripts:
        transcripts = load_raw('transcripts.json')
    stan_mentions_only = not os.path.exists(os.path.join(RAW_DIR, 'transcripts.json'))

    print(f'  Call metadata: {len(call_meta)} rows')
    print(f'  CRM context: {len(crm_context)} rows')
    print(f'  Transcripts: {len(transcripts)} rows {"(Stan-mention rows only)" if stan_mentions_only else "(full)"}')
    print(f'  Participants: {len(participants)} rows')

    # Import processing functions (these don't need databricks)
    # We duplicate them here to avoid the import issue
    import re

    def parse_transcript_sentences(sentence_json):
        if not sentence_json:
            return []
        try:
            segments = json.loads(sentence_json)
            if isinstance(segments, list):
                return [seg['text'] for seg in segments if isinstance(seg, dict) and seg.get('text')]
            return [sentence_json]
        except (json.JSONDecodeError, TypeError):
            if isinstance(sentence_json, str) and sentence_json.strip():
                return [sentence_json]
            return []

    def build_transcript_text(transcript_rows):
        all_segments = []
        for row in transcript_rows:
            segments = parse_transcript_sentences(row.get('sentence'))
            all_segments.extend(segments)
        return all_segments

    def extract_snippets(segments, config):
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
                        'snippet': snippet_text[:1500],
                        'position': round(i / max(len(segments), 1), 2)
                    })
        return snippets

    def classify_sentiment(snippets, config):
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
        for row in (crm_rows or []):
            if row.get('name') == 'Name' and row.get('object_type') == 'Account':
                return row.get('value', 'Unknown')
        return 'Unknown'

    def extract_deal_data(crm_rows):
        deal = {}
        for row in (crm_rows or []):
            obj_type = row.get('object_type', '')
            name = row.get('name', '')
            value = row.get('value')
            if obj_type in ('Opportunity', 'Deal'):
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
        if not stage:
            return 'unknown'
        stage_lower = stage.lower().strip()
        outcomes = config.get('deal_outcomes', {})
        for outcome, keywords in outcomes.items():
            for kw in keywords:
                if kw.lower() in stage_lower:
                    return outcome
        return 'open'

    # Build lookups
    meta_by_call = {r['id']: r for r in call_meta if r.get('id')}
    valid_call_ids = set(meta_by_call.keys())
    print(f'  Valid calls: {len(valid_call_ids)}')

    crm_by_call = {}
    for r in crm_context:
        cid = r.get('call_id')
        if cid:
            crm_by_call.setdefault(cid, []).append(r)

    transcripts_by_call = {}
    for r in transcripts:
        cid = r.get('call_id')
        if cid:
            transcripts_by_call.setdefault(cid, []).append(r)

    participants_by_call = {}
    for r in participants:
        cid = r.get('call_id')
        if cid:
            participants_by_call.setdefault(cid, []).append(r)

    # Process calls
    processed_calls = []
    for cid in valid_call_ids:
        meta = meta_by_call.get(cid, {})
        crm = crm_by_call.get(cid, [])
        t_rows = transcripts_by_call.get(cid, [])

        if stan_mentions_only and t_rows:
            # Each row already contains a Stan mention — build snippets directly from each row's sentence array
            snippets = []
            for row in t_rows:
                row_segments = parse_transcript_sentences(row.get('sentence'))
                if not row_segments:
                    continue
                row_text = ' '.join(row_segments)[:1500]
                # Find which search term matched
                matched_term = None
                for term in config['search_terms']:
                    if re.search(re.escape(term), row_text, re.IGNORECASE):
                        matched_term = term
                        break
                snippets.append({
                    'mention_term': matched_term or 'stan.ai',
                    'snippet': row_text,
                    'position': round(int(row.get('index', 0) or 0) / max(1, 100), 2)
                })
        else:
            segments = build_transcript_text(t_rows)
            snippets = extract_snippets(segments, config)

        sentiment = classify_sentiment(snippets, config)
        themes = classify_themes(snippets, config)
        company = resolve_company_from_crm(crm)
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

    # Build company profiles
    profiles = {}
    for call in processed_calls:
        company = call.get('company', 'Unknown')
        if company not in profiles:
            profiles[company] = {
                'company': company, 'mention_count': 0, 'calls': [],
                'sentiments': [], 'themes_flat': [], 'snippets': [],
                'deals': [], 'segment': None, 'total_arr': None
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
        deal = call.get('deal', {})
        if deal:
            p['deals'].append(deal)
            if deal.get('segment') and not p['segment']:
                p['segment'] = deal['segment']
            if deal.get('arr') and (p['total_arr'] is None or deal['arr'] > p['total_arr']):
                p['total_arr'] = deal['arr']

    result_profiles = []
    for company, p in profiles.items():
        if p['mention_count'] < config.get('min_mentions_for_profile', 1):
            continue
        dates = [c['call_date'] for c in p['calls'] if c.get('call_date')]
        dates_sorted = sorted(dates) if dates else []
        sentiment_counts = {}
        for s in p['sentiments']:
            sentiment_counts[s] = sentiment_counts.get(s, 0) + 1
        theme_counts = {}
        for t in p['themes_flat']:
            theme_counts[t] = theme_counts.get(t, 0) + 1
        deal_stages = [d.get('stage') for d in p['deals'] if d.get('stage')]
        deal_outcome = classify_deal_outcome(deal_stages[-1] if deal_stages else None, config)

        result_profiles.append({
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

    result_profiles.sort(key=lambda p: p['mention_count'], reverse=True)

    # Summary KPIs
    sentiment_counts = {}
    for c in processed_calls:
        s = c.get('sentiment', 'neutral')
        sentiment_counts[s] = sentiment_counts.get(s, 0) + 1
    theme_counts = {}
    for c in processed_calls:
        for t in c.get('themes', []):
            theme_counts[t] = theme_counts.get(t, 0) + 1
    monthly = {}
    for c in processed_calls:
        date_str = c.get('call_date', '')
        if date_str:
            month = date_str[:7]
            monthly[month] = monthly.get(month, 0) + 1
    monthly_trend = [{'month': m, 'count': cnt} for m, cnt in sorted(monthly.items())]

    summary = {
        'total_mentions': len(processed_calls),
        'unique_companies': len(set(c.get('company', 'Unknown') for c in processed_calls)),
        'total_calls': len(processed_calls),
        'sentiment_breakdown': sentiment_counts,
        'theme_frequency': theme_counts,
        'monthly_trend': monthly_trend,
        'detection_method': {'keyword': len(processed_calls)}
    }

    # Win/Loss
    wins, losses, open_deals, unknown = [], [], [], 0
    for p in result_profiles:
        entry = {
            'company': p['company'], 'mention_count': p['mention_count'],
            'last_mention': p.get('last_mention'), 'primary_sentiment': p.get('primary_sentiment'),
            'deal_stage': p.get('deal_stage'), 'segment': p.get('segment'), 'arr': p.get('arr')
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

    win_loss = {
        'wins': wins, 'losses': losses, 'open': open_deals,
        'unknown': unknown, 'win_rate': win_rate, 'total_decided': total_decided
    }

    payload = {
        'generated_at': datetime.now().isoformat(),
        'start_date': '2025-03-16',
        'lookback_months': 12,
        'summary': summary,
        'company_profiles': result_profiles,
        'all_calls': sorted(processed_calls, key=lambda c: c.get('call_date') or '', reverse=True),
        'win_loss': win_loss,
        'config': {
            'search_terms': config['search_terms'],
            'theme_labels': {k: k.replace('_', ' ').title() for k in config.get('theme_keywords', {}).keys()}
        }
    }

    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
    with open(OUTPUT_PATH, 'w') as f:
        json.dump(payload, f, indent=2, default=str)

    size_kb = os.path.getsize(OUTPUT_PATH) / 1024
    print(f'  Output: {OUTPUT_PATH} ({size_kb:.1f} KB)')
    print(f'  Summary: {summary["total_mentions"]} mentions across {summary["unique_companies"]} companies')
    print(f'  Profiles: {len(result_profiles)}')
    print('  Done.')


if __name__ == '__main__':
    main()
