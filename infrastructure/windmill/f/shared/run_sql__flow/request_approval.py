"""Shows the query to the person who approves it: the flow is suspended after this step (`suspend` in flow.yaml).

The approval URLs (wmill.get_resume_urls) are left out on purpose: anyone who can read the run, Claude included
through the MCP, could otherwise open them. The approval is given with the buttons of the run page.
"""

import datetime
import re


def main(sql: str, context: str, environment: str):
    if not (sql or "").strip():
        raise ValueError("The query is empty")
    if not (context or "").strip():
        raise ValueError("The context is empty: say why the query is run")
    if environment not in ("prod", "dev"):
        raise ValueError(f"Unknown environment: {environment}")
    # A fence longer than any run of backticks of the query, so that the query cannot close it
    fence = "`" * max([3] + [len(run) + 1 for run in re.findall(r"`+", sql + context)])
    return {
        # Also names the trace file: a step restarted by Windmill finds the file of its first try
        "requested_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "description": {
            "markdown": f"**Query to run on the {environment} database**\n\n{fence}sql\n{sql}\n{fence}\n\n"
            f"**Context**\n\n{fence}text\n{context}\n{fence}"
        },
    }
