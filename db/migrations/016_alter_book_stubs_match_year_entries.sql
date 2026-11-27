-- DRAFT (2026-11-27): NOT APPLIED; awaiting approval.
-- After applying: the re-pull writes user_year_books.entries once UPSERT_YEAR includes it
-- (parse_year_in_books already returns `entries`).

-- 1) book_stubs -> alexandria edition mapping (offline; no book-page requests).
--    Filled by scripts/enrichment/match_book_stubs.py from normalized title + author (author_id
--    when the feed gave one). Only unique matches are stored: a key that maps to more than one
--    work (alexandria.sim_books_url_id) is left NULL. The stored edition is the one
--    edition_exclusions keeps for that work when there is one. Not a foreign key, like the other
--    re-pull book IDs.
-- 2) user_year_books.entries: covers the Year in Books page showed before de-duplication. The
--    page shows at most 99, so entries = 99 with books_read > entries means the list is capped;
--    a smaller gap is Goodreads' own count (e.g. re-reads), not missing markup. NULL for rows
--    written before this column existed.
-- Both are nullable ADD COLUMNs (metadata-only; no table rewrite).
-- Rollback:
--   ALTER TABLE public.book_stubs DROP COLUMN match_book_id, DROP COLUMN match_method, DROP COLUMN matched_at;
--   ALTER TABLE public.user_year_books DROP COLUMN entries;

ALTER TABLE public.book_stubs
    ADD COLUMN match_book_id text,
    ADD COLUMN match_method text CHECK (match_method IN ('title_author_id', 'title_author', 'short_title_author')),
    ADD COLUMN matched_at timestamptz,
    ADD CONSTRAINT book_stubs_match_complete CHECK ((match_book_id IS NULL) = (match_method IS NULL));

ALTER TABLE public.user_year_books
    ADD COLUMN entries smallint CHECK (entries >= 0);
