"""Shared consistency rules for the Sandbox cursor page wire format."""

from evaluation.observation_schema import Page


def page_start(page: Page) -> int | None:
    parts = page.after.split(":")
    if not (
        1 <= len(parts) <= 2
        and all(0 < len(x) <= 19 and x.isascii() and x.isdigit() for x in parts)
    ):
        return None
    start = int(parts[0])
    high = page.high_watermark
    size = min(high - start, page.limit)
    end = start + size
    if (
        size < 0
        or (len(parts) == 2 and int(parts[1]) != high)
        or page.sequences != list(range(start + 1, end + 1))
        or page.has_more != (end < high)
        or page.next_cursor != (f"{end}:{high}" if page.has_more else str(end))
        or page.payloads_match is False
    ):
        return None
    return start
