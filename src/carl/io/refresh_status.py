"""Indexed refresh-child scope, including historical run-only request edges."""

from carl.core.json import encode_json

REFRESH_CHILD_WORK_IDENTIFIERS = """
SELECT request.work_item_id AS id
FROM work_requests AS request INDEXED BY work_requests_refresh_work
WHERE json_extract(request.context_json, '$.search_refresh_work_identifier') IS NOT NULL
  AND json_extract(request.context_json, '$.search_refresh_work_identifier') = ?
  AND request.requester_kind_parts_json IN (SELECT value FROM json_each(?))
UNION
SELECT request.work_item_id AS id
FROM work_requests AS request INDEXED BY work_requests_refresh_run
WHERE json_extract(request.context_json, '$.refreshed_search_run_record_identifier') IS NOT NULL
  AND json_extract(request.context_json, '$.refreshed_search_run_record_identifier') = ?
  AND request.requester_kind_parts_json IN (SELECT value FROM json_each(?))
"""


def refresh_child_bindings(
    refresh_work_identifier: str,
    refreshed_search_run_record_identifier: str | None,
    requester_kinds: tuple[tuple[str, ...], ...],
) -> tuple[str, str, str | None, str]:
    kinds = encode_json([encode_json(list(kind)) for kind in requester_kinds])
    return refresh_work_identifier, kinds, refreshed_search_run_record_identifier, kinds
