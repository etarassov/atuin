# Recent-history store

`recent.db` is a rebuildable projection of the newest 10,000 rows eligible for ordinary user history in the authoritative `history.db`: live rows that are not AI-agent commands, classified by the same SQL the query filters use (`database::is_agent_sql`). A raw newest-rows window is almost entirely agent commands on a developer machine (measured: 9,946 of 10,000, leaving 37 default-search results), which starves the default search; the user window restores it (measured: all 200 default results, identical order). The store exists to keep common searches off the large history file. It contains command text and needs the same filesystem protection as history.

## Correctness rules

- `history.db` stays authoritative. Successful history writes return their normal result even when cache maintenance fails.
- Every authoritative `save`, `save_bulk`, `update`, and `delete_rows` transaction advances `recent_store_generation`. Incremental cache writes commit only from the immediately preceding generation. A crash, failed write, or racing publication therefore produces a detectable miss.
- Build from one read snapshot in timestamp/ID keyset pages of at most 1,000 rows. Publish a temporary database only after every page and the metadata commit complete.
- Serve search only from a ready projection at the current generation. A forward first page must have a positive limit, no offset, a full result page, and the all-user author filter (`filter_options.authors == all_user_author_filter()`) — the projection holds user rows only, so agent-inclusive, all-authors, and named-author searches run the full query. Every other query runs the canonical full-database SQL.
- The rebuild's source query and `RecentWrite::save` use the same agent classification as the query filters (SQL `is_agent_sql` for the rebuild, `History::is_agent` for incremental saves); the two classifiers are kept in agreement by the author-filter tests. An agent row therefore never enters the projection, so agent activity cannot displace user rows from the window.
- Fetch one row past the limit from the projection and require every fetched timestamp to differ from its neighbour. Equal timestamps in a returned page, and a timestamp tie across the rebuild boundary, require the full query. The canonical outer ordering has no ID tie-break, so a tie could otherwise order differently in the projection than in full history.
- Recheck the authoritative generation after reading the projection, and only then serve the page. A write that lands while the projection query runs must not leak into a served answer.
- Daemon result IDs may hydrate from the projection only when every ID is present at the matching generation. Agent rows are never in the projection, so an ID set containing one hydrates from full history. Otherwise, hydrate from full history and preserve daemon order.
- Start a rebuild after an exact fallback answer. Never block a correct answer on rebuilding and never return a partial projection.
- The full-history count runs after the first populated interactive frame, not from the projection. Its value covers all live history.

Data safety and exact results take priority over latency. Latency takes priority over implementation convenience. Do not change the 10,000-row capacity or these fallback rules without a signed design change.
