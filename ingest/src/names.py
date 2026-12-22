"""Name normalisation used for ENTITY_NAME.name_norm and Ex.21 matching."""
import re
import unicodedata

# Legal-form suffixes stripped from the END of a name. "holdings"/"group" are deliberately
# kept: they distinguish real entities (e.g. "Acme Holdings" vs "Acme").
LEGAL_SUFFIXES = {
    "inc", "incorporated", "corp", "corporation", "co", "company", "llc", "lp", "llp", "lllp",
    "ltd", "limited", "plc", "sa", "ag", "nv", "bv", "gmbh", "sarl", "srl", "spa", "pte", "pty",
    "ulc", "kk", "oy", "ab", "as", "asa", "de", "cv", "sas",
}


def normalize_name(name: str) -> str:
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    s = s.lower().replace("&", " and ").replace(".", "").replace("'", "")
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    tokens = s.split()
    if tokens and tokens[0] == "the":
        tokens = tokens[1:]
    stripped = list(tokens)
    while len(stripped) > 1 and stripped[-1] in LEGAL_SUFFIXES:
        stripped.pop()
    return " ".join(stripped) or " ".join(tokens)
