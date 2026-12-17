"""Classify high-confidence credential literals without returning matched text."""

import base64
import binascii
import re
import unicodedata

CREDENTIAL_REJECTED = "credential_content_rejected"


class CredentialContentError(ValueError):
    """Refuse admission without reflecting the rejected input."""

    def __init__(self):
        """Expose a stable, content-free reason."""
        super().__init__(CREDENTIAL_REJECTED)


def contains_credential(value):
    """Inspect string values in an already validated JSON payload."""
    if isinstance(value, str):
        return credential_reason(value) is not None
    if isinstance(value, dict):
        return any(
            contains_credential(key) or contains_credential(item) for key, item in value.items()
        )
    if isinstance(value, (list, tuple)):
        return any(contains_credential(item) for item in value)
    return False


def reject_credential_content(value):
    """Refuse a contaminated value at a persistence or transport boundary."""
    if contains_credential(value):
        raise CredentialContentError()


def detach_arguments(value):
    """Return a detached copy so later caller mutation cannot bypass screening.

    Tool arguments and Owner events are JSON-shaped trees of dicts, lists and
    scalar leaves. Callers may retain the original mapping and mutate it while an
    asynchronous client awaits connection setup or retry delay. Screening and the
    transmitted payload must therefore share one detached snapshot.
    """
    if isinstance(value, dict):
        return {key: detach_arguments(item) for key, item in value.items()}
    if isinstance(value, list):
        return [detach_arguments(item) for item in value]
    if isinstance(value, tuple):
        return tuple(detach_arguments(item) for item in value)
    return value


_PRIVATE_KEY = re.compile(
    r"-----BEGIN (?:[A-Z0-9 ]+ )?PRIVATE KEY(?: BLOCK)?-----"
    r"\s+[A-Za-z0-9+/]{16,}={0,2}(?=\s|$)"
)
# DigitalOcean v1 tokens carry a token-kind prefix and a 256-bit hex value.
# ASCII identifier boundaries also allow adjacent Chinese prose.
_DIGITALOCEAN_TOKEN = re.compile(r"(?<!\w)(?:dop_v1_|doo_v1_|dor_v1_)[0-9a-f]{64}(?!\w)", re.ASCII)
_STRUCTURED_TOKEN = re.compile(
    r"(?<![\w-])(?:"
    r"sk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_-]{12,}"
    r"|(?:gh[pousr]_|github_pat_)[A-Za-z0-9_]{16,}"
    r"|(?:AKIA|ASIA)[A-Z0-9]{16}\b"
    r"|xox[baprs]-[A-Za-z0-9-]{10,}"
    r"|(?:whsec_|npm_|glpat-|[sr]k_live_)[A-Za-z0-9_-]{12,}"
    r"|(?:sk|ghp|gho|xoxb)[-_][A-Za-z0-9_-]{2,}\.{3}[A-Za-z0-9_-]{2,}"
    r")"
)
# Narrow Python adaptations of the Slack App and SendGrid rules in Betterleaks v1.10.1.
# Upstream attribution and source links are in LICENSES/Betterleaks.txt.
_ADDITIONAL_PROVIDER_PREFIX = re.compile(r"xapp-(?=[0-9]-[A-Z0-9])|SG\.(?=[A-Za-z0-9_-]{22}\.)")
_ADDITIONAL_PROVIDER_TOKEN = re.compile(
    r"(?<![\w-])(?:"
    r"xapp-[0-9]-[A-Z0-9]{6,64}-[0-9]{6,32}-[A-Za-z0-9]{32,128}"
    r"|SG\.[A-Za-z0-9_-]{22}\.[A-Za-z0-9_-]{43}"
    r")(?![\w-])"
)
_URL = re.compile(
    r"(?<![A-Za-z0-9+.-])[A-Za-z][A-Za-z0-9+.-]{0,31}://"
    r"[^/:\s@?#]{1,2048}:(?P<value>[^/\s@?#]{1,2048})@"
)
_AUTH = re.compile(
    r"\bauthorization(?:[ \t]+header)?[\"']?[ \t]*(?:is\b|[:=])[ \t]*"
    r"[\"']?(?:Bearer[ \t]+(?P<bearer>[A-Za-z0-9._~+/-]{8,}={0,2})"
    r"|Basic[ \t]+(?P<basic>[A-Za-z0-9+/]{3,}={0,2}))",
    re.IGNORECASE,
)
# Keep regex alternatives distinct from shell pipelines in Hermes scans.
_ENV_CALL_PATTERNS = (r"os\.getenv", r"os\.environ\.get", "env")
_ENV_CALL = "(?:" + "|".join(_ENV_CALL_PATTERNS) + ")"
_ENV_ARG = r"[\"'][A-Za-z_]\w*[\"']"
_ENV_FALLBACK = re.compile(
    rf"{_ENV_CALL}\(\s*{_ENV_ARG}\s*,\s*(?:default\s*=\s*)?"
    r"(?P<value>\"[^\"\r\n]{1,512}\"|'[^'\r\n]{1,512}')\s*\)"
)
_ASSIGNMENT = re.compile(
    r"(?ix)"
    r"(?:\b(?:(?P<aws_secret>AWS_SECRET_ACCESS_KEY)|"
    r"(?:[A-Z][A-Z0-9]+_)?(?:api[_ -]?key|access[_ -]?token|"
    r"refresh[_ -]?token|auth[_ -]?token|client[_ -]?secret|"
    r"deploy[_ -]?key|signing[_ -]?secret|secret[_ -]?key|password|"
    r"passphrase|token|secret))\b|密钥|口令|密码|令牌)"
    r"(?:[ \t]+for[ \t]+[\w-]+(?:[ \t]+[\w-]+){0,2})?"
    r"[\"'`]?[ \t]*(?:(?P<prose>is\b|was\b|:|为|是)|equals?\b|=)[ \t]*"
    rf"(?P<value>{_ENV_CALL}\([^\r\n)]{{1,512}}\)"
    r"|\"[^\"\r\n]{1,512}\"|'[^'\r\n]{1,512}'|`[^`\r\n]{1,512}`"
    r"|[^\s,;]{1,512})"
)
# The alphabet and length are specific to the value, but are not unique to AWS.
_AWS_SECRET_VALUE = re.compile(r"[A-Za-z0-9/+=]{40}")
_REFERENCE_SCHEMES = (
    "env",
    "vault",
    "op",
    "secret",
    "secretsmanager",
    "bitwarden",
    "aws-secretsmanager",
)
_REFERENCE_SCHEME_PATTERN = "|".join(_REFERENCE_SCHEMES)
_REFERENCE = re.compile(
    r"(?:\$\{(?:env:)?[A-Za-z_][A-Za-z0-9_]*}|\$[A-Z_][A-Z0-9_]*|%[A-Z_][A-Z0-9_]*%"
    r"|AWS_SECRET_ACCESS_KEY|[A-Z][A-Z0-9_]+_(?:API_KEY|TOKEN|PASSWORD|SECRET)"
    r"|\{\{[^{}]+\}\}|<[A-Za-z_][\w -]*>|"
    rf"{_ENV_CALL}\(\s*{_ENV_ARG}\s*\)"
    r"|os\.environ\[[\"'][A-Za-z_]\w*[\"']\]|process\.env\.[A-Za-z_]\w*"
    rf"|(?:{_REFERENCE_SCHEME_PATTERN})://\S+"
    r"|arn:(?:aws|aws-cn|aws-us-gov):secretsmanager:[a-z0-9-]+:\d{12}:secret:[\w/+=.@-]+"
    r"|(?:YOUR|REPLACE|INSERT|ENTER|EXAMPLE|PLACEHOLDER)(?:_[A-Z0-9]+)+)"
)
_POLICY_REFERENCE = re.compile(
    r"(?:managed|stored|rotated|provided|loaded|retrieved) (?:in|by|via|from) "
    r"(?:[A-Za-z][A-Za-z -]{0,39})",
    re.IGNORECASE,
)
_POLICY_PREDICATES = frozenset(
    {"configured", "delivered", "generated", "provisioned", "retrieved", "validated"}
)
# Match complete policy clauses so arbitrary trailing words remain credential candidates.
_POLICY_CLAUSE = re.compile(
    r"(?:(?:generated[ \t]+randomly|randomly[ \t]+generated)"
    r"(?:[ \t]+by[ \t]+(?:a|the)[ \t]+password[ \t]+manager)?"
    r"|configured[ \t]+through[ \t]+(?:an[ \t]+environment[ \t]+variable|environment[ \t]+variables)"
    r"|provisioned[ \t]+during[ \t]+deployment)"
    r"(?=[ \t]*(?:[.,;](?=\s|$)|[\r\n]|$))"
)
_NEXT_SENTENCE = re.compile(r"[ \t]+[A-Z]")
_POLICY_WORDS = frozenset(
    {
        "argon2id",
        "bcrypt",
        "sha256",
        "sha-256",
        "required",
        "optional",
        "stored",
        "managed",
        "rotated",
        "encrypted",
        "redacted",
        "disabled",
        "unset",
        "empty",
        "none",
        "null",
        "dummy",
        "example",
        "placeholder",
        "changeme",
        "change-me",
        "replace-me",
        "your-token-here",
        "your-api-key",
        "your-api-key-here",
    }
)


def _literal(value):
    """Normalize assignment punctuation and skip common references/placeholders."""
    value = value.rstrip(".,;。")
    fallback = _ENV_FALLBACK.fullmatch(value)
    if fallback:
        value = fallback["value"]
    quoted = value.startswith(("'", '"', "`")) and value.endswith(value[0])
    value = (value[1:-1] if quoted else value).replace("`", "")
    if (
        value.casefold() in _POLICY_WORDS
        or _REFERENCE.fullmatch(value)
        or _REFERENCE.fullmatch(value.removesuffix(")"))
        or _POLICY_REFERENCE.fullmatch(value)
    ):
        return "", quoted
    return value, quoted


def _has_authorization_literal(match):
    """Distinguish Basic credentials from prose about the authentication scheme."""
    if match["bearer"] is not None:
        return bool(_literal(match["bearer"])[0])
    try:
        decoded = base64.b64decode(match["basic"], validate=True).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError):
        return False
    username, delimiter, password = decoded.partition(":")
    return bool(delimiter and (username or password) and decoded.isprintable())


def credential_reason(text):
    """Return a stable reason for a recognized literal, or None."""
    assignment_text = unicodedata.normalize("NFKC", text).translate(
        {ord("‘"): "'", ord("’"): "'", ord("“"): '"', ord("”"): '"'}
    )
    text = assignment_text.replace("`", "")
    if _PRIVATE_KEY.search(text):
        return "private_key"
    if _STRUCTURED_TOKEN.search(text):
        return "structured_token"
    if "_v1_" in text and _DIGITALOCEAN_TOKEN.search(text):
        return "structured_token"
    if "xapp-" in text or "SG." in text:
        for prefix in _ADDITIONAL_PROVIDER_PREFIX.finditer(text):
            if _ADDITIONAL_PROVIDER_TOKEN.match(text, prefix.start()):
                return "structured_token"
    if any(_literal(match["value"])[0] for match in _URL.finditer(text)):
        return "url_credentials"
    if any(_has_authorization_literal(match) for match in _AUTH.finditer(text)):
        return "authorization_header"
    for match in _ASSIGNMENT.finditer(assignment_text):
        value, quoted = _literal(match["value"])
        if len(value) < (4 if quoted else 8):
            continue
        if match["aws_secret"] and _AWS_SECRET_VALUE.fullmatch(value):
            return "credential_assignment"
        if len(value) >= 8 and value.isalpha() and value.islower():
            if (
                match["prose"]
                and not quoted
                and (
                    _POLICY_CLAUSE.match(assignment_text, match.start("value"))
                    or (
                        value in _POLICY_PREDICATES
                        and match["value"] == value + "."
                        and _NEXT_SENTENCE.match(assignment_text, match.end())
                    )
                )
            ):
                continue
            return "credential_assignment"
        if any(char.isdigit() or char in "_-+/!@#$%^&*" for char in value):
            return "credential_assignment"
        if quoted and (" " in value or (value.lower() != value and value.upper() != value)):
            return "credential_assignment"
    return None
