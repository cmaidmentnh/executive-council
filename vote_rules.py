"""
Read an item's outcome and each councilor's vote from its Minutes text.

Used by parse_minutes.py (new Minutes) and reapply_vote_rules.py (re-reading stored text).

The Minutes say how a vote went in a handful of ways:
  "Authorized, with Councilors Stephen and Wheeler voting no, ..."
  "... Councilors Volinsky, Prescott and Pappas voted no"
  "with Councilor Sununu recusing himself"          -> recused (stored as abstain)
  "with Councilor Gatsas abstaining" / "abstained"   -> abstain
  "... on a roll call vote as follows: Councilor Kenney - yes, Councilor Stevens - no, ..."
  "with all Councilors voting no"
and the outcome with a leading marker: "TABLED -", "DENIED -", "FAILED -", "WITHDRAWN -",
"NOT USED", "REMOVED -", "VOTED DOWN -". Items voted in several steps (a failed motion to table,
then approval) are read from the last motion only, because that is the vote that decided the item.
"""
import re

DASH = r"\s*[-–—:]\s*"

# Leading markers -> outcome. Checked against the start of the text.
LEAD_OUTCOMES = [
    (r"(?:TABLED|YABLED)\b", "tabled"),
    (r"(?:DENIED|FAILED|VOTED DOWN)\b", "denied"),
    (r"WITHDRAWN\b", "withdrawn"),
    (r"REMOVED\b", "withdrawn"),        # "REMOVED - The Governor removed the request ..."
    (r"NOT USED\b", "not_used"),
]

# Fragment left over when the parser splits "voted to remove item #32 from the table - which
# was originally tabled at ..." from the vote that follows. It is not a vote on the item.
FRAGMENT_RE = re.compile(r"^\W*(?:from the table\b|which was (?:originally )?tabled\b)", re.I)

MOTION_SPLIT_RE = re.compile(
    r"(?=\bThe Governor and (?:Executive )?Council,? on (?:a )?(?:motion|roll call)\b)"
    r"|(?=\bFollowing (?:further )?discussion\b)"
    r"|(?=\bAfter (?:further )?discussion\b)"
    r"|(?=\bThen,? (?:the Governor|Councilor)\b)"
    r"|(?=\bCouncilor [A-Z][\w.]+(?: [A-Z][\w.]+)? made a motion\b)"
    r"|(?=\bOn [A-Z][a-z]+ \d{1,2}, \d{4}:)"
    r"|(?=\bThe Governor and Council (?:then )?(?:re)?voted\b)", re.I)
# Text of the next item that bled into this one ("... # 16 The Governor and Council on motion ...")
BLEED_RE = re.compile(r"\s#\s?\d+[A-Z]?\s+(?=The Governor and (?:Executive )?Council\b)")
DENY_MOTION_RE = re.compile(r"\bvoted to deny\b|\bunanimously (?:voted to )?den(?:y|ied)\b", re.I)
REMOVE_MOTION_RE = re.compile(r"\bremove (?:items? )?#?[\w&# ]{0,20}?(?:above )?from the table\b", re.I)
APPROVE_MOTION_RE = re.compile(r"\b(?:approv|authoriz|adopt this item|confirm|accept)", re.I)
DECIDING_RE = re.compile(r"\b(voted|authoriz|approv|confirm|tabled?\b|deny|denied|fail|accept|adopt|remove)", re.I)

NAME_LIST = r"((?:Councilors?\s+)?[A-Z][\w.'’]+(?:\s+[A-Z][\w.'’]+)?" \
            r"(?:\s*(?:,|,?\s+and)\s+(?:Councilors?\s+)?[A-Z][\w.'’]+(?:\s+[A-Z][\w.'’]+)?)*)"

NO_RE = re.compile(r"\bCouncilors?\s+" + NAME_LIST + r",?\s+(?:voting|voted|vote)\s+(?:no|nay|in the negative|against)\b")
ABSTAIN_RE = re.compile(r"\bCouncilors?\s+" + NAME_LIST + r",?\s+(?:abstain(?:ing|ed|s)?)\b")
RECUSE_RE = re.compile(r"\bCouncilors?\s+" + NAME_LIST + r",?\s+(?:recus(?:ing|ed|es)|recuse)\b")
ROLL_RE = re.compile(r"Councilor\s+([A-Z][\w.'’]+(?:\s+[A-Z][\w.'’]+)?)" + DASH +
                     r"(yes|no|nay|aye|absent|abstain(?:ed|ing)?|recus(?:ed|ing)(?:\s+(?:himself|herself))?|present)\b",
                     re.I)
ALL_NO_RE = re.compile(r"\ball\s+(?:five\s+)?Councilors\s+voting\s+no\b|\bunanimously\s+(?:voted\s+to\s+)?den(?:y|ied)\b", re.I)


def clean(text):
    t = re.sub(r"\s+", " ", text or "").strip()
    t = re.sub(r"^\[Removed from consent\]\s*", "", t)
    t = t.lstrip("·~ -–—*")
    m = BLEED_RE.search(t)
    return t[:m.start()] if m and m.start() > 40 else t


def is_fragment(text):
    t = clean(text)
    return bool(FRAGMENT_RE.match(t)) and len(t) < 160


def outcome(text):
    """approved / denied / tabled / withdrawn / not_used / split."""
    t = clean(text)
    if t.upper().startswith("SPLIT"):
        return "split"
    for pat, out in LEAD_OUTCOMES:
        if re.match(pat, t):
            return out
    head = t[:60].lower()
    if "not used" in head:
        return "not_used"
    if re.match(r"tabled\b", head):
        return "tabled"
    last = deciding_segment(t)
    if re.search(r"\b(?:failed to (?:authorize|approve|pass|confirm)|request was denied|voted to deny|motion (?:to (?:approve|authorize) )?failed\b(?! to table))", last, re.I) \
            and not re.search(r"motion to table (?:failed|was defeated)", last, re.I):
        return "denied"
    if re.search(r"\bvoted to table\b|\bremains? on the table\b", last, re.I) and not re.search(
            r"\bremove[ds]? (?:item #?\S+ )?from the table\b", last, re.I):
        return "tabled"
    return "approved"


def deciding_segment(text):
    """The last motion in the text that decided something."""
    t = clean(text)
    parts = [p for p in MOTION_SPLIT_RE.split(t) if p and p.strip()]
    for p in reversed(parts):
        if re.search(r"there being no second", p, re.I) and len(ROLL_RE.findall(p)) < 3:
            continue  # a motion that died for lack of a second was never voted on
        if DECIDING_RE.search(p):
            return p
    return t


def _names(chunk):
    chunk = re.sub(r"\bCouncilors?\s+", "", chunk)
    return [n.strip(" .,") for n in re.split(r"\s*,\s*(?:and\s+)?|\s+and\s+", chunk) if n.strip(" .,")]


def resolve(name, seated, aliases):
    """Map a name from the Minutes to a seated councilor's surname, or None.
    seated: {surname_lower: surname}; aliases: {alias_lower: surname} for seated councilors only."""
    n = re.sub(r"[^\w.' ]", "", name).strip().lower()
    n = re.sub(r"^(?:councilors?|exec(?:utive)? councilors?)\s+", "", n)
    if n in seated:
        return seated[n]
    if n in aliases:
        return aliases[n]
    last = n.split()[-1] if n.split() else n
    if last in seated:
        return seated[last]
    if last in aliases:
        return aliases[last]
    for s in seated:  # "Liot Hill" written "Hill", "Van Ostern" written "Ostern"
        if s.endswith(" " + last):
            return seated[s]
    return None


def votes(text, seated, aliases):
    """{surname: 'no'|'abstain'|'absent'} for councilors who did not vote yes, read from the deciding
    motion; plus a list of names that could not be matched to a seated councilor."""
    seg = deciding_segment(text)
    seg = re.sub(r"[^.]*\boriginally\s+voted\b[^.]*\.?", " ", seg, flags=re.I)  # a vote later reconsidered
    out, unknown = {}, []

    roll = ROLL_RE.findall(seg)
    if len(roll) >= 3:
        for name, how in roll:
            s = resolve(name, seated, aliases)
            if not s:
                unknown.append(name)
                continue
            how = how.lower()
            if how in ("no", "nay"):
                out[s] = "no"
            elif how.startswith(("abstain", "recus", "present")):
                out[s] = "abstain"
            elif how == "absent":
                out[s] = "absent"
        return out, unknown

    if ALL_NO_RE.search(seg):
        return {s: "no" for s in seated.values()}, unknown

    for rx, how in ((NO_RE, "no"), (ABSTAIN_RE, "abstain"), (RECUSE_RE, "abstain")):
        for m in rx.finditer(seg):
            for name in _names(m.group(1)):
                s = resolve(name, seated, aliases)
                if s:
                    out.setdefault(s, how) if how != "no" else out.__setitem__(s, "no")
                else:
                    unknown.append(name)
    return out, unknown


def _flip(v, everyone):
    """Swap for/against: named 'no' become yes (omitted), everyone else who voted becomes 'no'."""
    out = {}
    for s in everyone:
        x = v.get(s)
        if x in ("abstain", "absent"):
            out[s] = x
        elif x != "no":
            out[s] = "no"
    return out


def analyze(text, seated, aliases):
    """(outcome, {surname: 'no'|'abstain'|'absent'}, unknown_names) for one item.

    Votes are on the item: 'no' means against it. Where the deciding motion was a motion to deny
    (pardon hearing requests) or a failed motion to take the item off the table, the positions
    are flipped so they still read as for or against the item (or, for a tabled item, its tabling).
    A deciding approval motion with three or more no votes failed."""
    out = outcome(text)
    seg = deciding_segment(text)
    v, unknown = votes(text, seated, aliases)
    n_no = sum(1 for x in v.values() if x == "no")
    everyone = set(seated.values())
    if out == "split":
        return out, v, unknown
    if DENY_MOTION_RE.search(seg) and not ALL_NO_RE.search(seg):
        v = _flip(v, everyone)
        if out == "approved":
            out = "denied"
    elif REMOVE_MOTION_RE.search(seg) and (n_no >= 3 or re.search(r"remains? on the table", seg, re.I)) \
            and not re.search(r"fail(?:ed)? to (?:approve|authorize|pass)|\b(?:approved|authorized)\b", seg, re.I):
        v = _flip(v, everyone)  # 'no' on taking it off the table = for keeping it tabled
        out = "tabled"
    elif n_no >= 3 and out == "approved" and APPROVE_MOTION_RE.search(seg) \
            and not re.search(r"\bvoted to table\b", seg, re.I):
        out = "denied"
    return out, v, unknown
