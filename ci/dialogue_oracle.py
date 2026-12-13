import re


def addressed(text, handle):
    return re.search(r"@" + re.escape(handle) + r"(?![A-Za-z0-9_-])", text) is not None


def has_41(text):
    if re.search(r"\b(?:not|never|wrong|incorrect|isn't|isnt|don't|dont)\b|≠", text, re.IGNORECASE):
        return False
    return re.search(r"\b41\b", text) is not None


def valid_question(text, addressee):
    return "17 + 24" in text and addressed(text, addressee)


def valid_answer(text, addressee):
    return has_41(text) and addressed(text, addressee)


def valid_response(text, addressee):
    return has_41(text) and addressed(text, addressee)


def assistant_entries(messages):
    return [
        message for message in messages
        if message.get("type") == "assistant" or message.get("info", {}).get("role") == "assistant"
    ]


def transcript_strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for child in value.values():
            yield from transcript_strings(child)
    elif isinstance(value, list):
        for child in value:
            yield from transcript_strings(child)


def transcript_supports(text, messages):
    if not text:
        return False
    return any(
        text in candidate
        for entry in assistant_entries(messages)
        for candidate in transcript_strings(entry)
    )


def positive_token_usage(session):
    tokens = session.get("tokens", {})
    return any(tokens.get(key, 0) > 0 for key in ("output", "reasoning", "total"))
