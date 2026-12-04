# Site design system (Dec 2026 redesign)

The site no longer uses Tailwind. Every page uses `static/site.css` and the macros in
`templates/_macros.html`. Look at `templates/index.html` (home) as the reference page.

## Hard rules
- No Tailwind classes anywhere (`flex`, `px-4`, `text-slate-500`, `rounded-lg` ... are gone). Use the classes below.
- No rounded corners, no drop shadows, no pills, no emojis. Icons are inline SVG (`ui.icon(...)`).
- Accents are borders (left border on panels/tables/tiles), not background fills.
- Copy: plain and specific. No em dashes. No marketing flourishes. Sentence case except eyebrows/table heads (CSS uppercases those).
- Numbers and dollar amounts use `.num` (IBM Plex Mono, tabular) and right-align in tables.
- Department names: `|dept` filter (title case). Item headline when there is no vendor: `|item_title`. Money: `|currency`. Dates: `|short_date` / `|compact_date`.
- Don't put page-specific CSS in site.css. If a page truly needs a few rules, put them in `{% block head %}<style>...</style>{% endblock %}` in that template.

## Page skeleton (inner pages)
```jinja
{% extends "base.html" %}
{% import "_macros.html" as ui %}
{% block title %}Thing — Granite State G&amp;C Tracker{% endblock %}
{% block description %}One specific sentence for search results.{% endblock %}
{% block hero %}
{% call ui.phead("Page title", crumbs=[("Councilors","/councilors"),("John Stephen",None)], lede="One sentence.") %}
  <div class="phead-stats">
    <div class="phead-stat"><b>4,831</b><span>Yes votes</span></div>
    <div class="phead-stat hot"><b>58</b><span>No votes</span></div>
  </div>
  <div class="phead-actions"><a class="btn btn-light btn-sm" href="...">{{ ui.icon('download') }} CSV</a></div>
{% endcall %}
{% endblock %}
{% block content %}
<div class="wrap page stack"> ...sections... </div>
{% endblock %}
```
(`ui.phead` with no caller: `{{ ui.phead("Title", crumbs=[...], lede="...") }}`.)

## Components (site.css)
- Layout: `.wrap`, `.page`, `.stack` (28px vertical rhythm), `.grid-2`, `.grid-3`, `.grid-4`, `.grid-main` (wide left + narrow right), `.row`, `.row-between`.
- Section heading: `<div class="section-title"><h2>Title</h2><a href="">All &rarr;</a></div>`
- Panel: `<section class="panel [accent-gold|accent-red|accent-green]"><div class="panel-head"><h2>Title</h2><a class="more" href="">More &rarr;</a></div><div class="panel-body">...</div></section>`
- Linked list inside a panel: `<div class="list"><a class="list-row" href=""><span class="t">Main</span><span class="s">sub</span>...</a></div>`
- Stat strip: `<div class="stats"><div class="stat"><div class="k">Label</div><div class="v">123</div></div>...</div>`
- Table: `<div class="tbl-wrap"><table class="tbl"><thead><tr><th>..</th><th class="num">Amount</th></tr></thead><tbody>..<td class="num">..</td></tbody></table></div>`. `.desc` for long text cells (use `<span class="clamp-2">` to clamp), `.hide-sm` hides a column on phones, `tr.flag` marks a row with a red left edge.
- Filters bar: `<form class="filters"><div class="field grow"><label>Search</label><input class="input" ...></div><div class="field"><label>Year</label><select class="select">..</select></div><button class="btn">Apply</button></form>`
- Tags: `ui.tag(outcome)` for approved/denied/tabled/withdrawn/confirmed/nominated. `ui.flags(item, late_ok)` adds Late / Tabled / Sole source (pass `late_ok` from `_flag_trust(db, meeting_id)[0]`; late flags are unreliable on some agendas). Literal: `<span class="tag tag-contested">3 split</span>`.
- Party square: `ui.party('R')`.
- Vote squares (one per councilor, District 1 to 5): `ui.votes(vote_map[action_id])` and `ui.votes_legend()`. Build the map in the route with `vote_map(db, action_ids)`.
- Full ballot for one vote (item page): `<div class="ballot"><div class="no"><div class="who">Name</div><div class="tiny muted">District 4</div><div class="how">No</div></div>...</div>` (class `no` / `abstain` / none for yes).
- Bars: `<div class="bar red"><i style="width:40%"></i></div>`; `.barrow` = label + value + bar row.
- Column chart: `.cols` with `<a><i style="height:%"></i><small>label</small></a>` children.
- Agreement grid: `table.matrix`.
- Key/value facts: `<dl class="kv"><dt>Vendor</dt><dd>..</dd>...</dl>`
- Documents: `<a class="doc" href="">{{ ui.icon('pdf') }} Filename</a>`
- Timeline: `<ul class="timeline"><li class="[no]">..</li></ul>`
- Pager: `{{ ui.pager(page, pages, total, 'items') }}` (keeps current query args).
- Buttons: `.btn`, `.btn-gold`, `.btn-ghost`, `.btn-light` (on dark header), `.btn-sm`.
- Empty: `<div class="empty">No items match.</div>`; alerts: `.alert`, `.alert.ok`, `.alert.info`.

## Backend helpers (app.py)
`vote_map(db, action_ids)`, `action_for_item(db, item)` (handles zero-padded numbers like "06" and block votes), `_flag_trust(db, meeting_id)`, `_outcome(action)`, `term_tallies(db)`, `agreement_matrix(db)`,
`CURRENT_TERM_START`. Data gotchas: `council_actions` joins agenda items on
`(meeting_id, item_number, COALESCE(sub_item,''))`; an amendment's `amount` is the new contract
total, not the increase; `outcome='denied'` rows whose description starts "TABLED -" are tablings.
