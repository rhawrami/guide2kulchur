-- RAN:
    -- THU Nov 26 2026

-- derived table: book IDs to exclude so one edition per Goodreads work remains
-- (work = alexandria.sim_books_url_id). Built read-only by scripts/analysis/edition_exclusions.py
-- and applied together with its first load, in one transaction, by that script's `load` command.
-- Unlike the scraped tables, every row comes from alexandria, so the foreign key always holds.
-- Rollback: DROP TABLE public.edition_exclusions;

CREATE TABLE public.edition_exclusions (
    book_id text PRIMARY KEY
        REFERENCES public.alexandria (book_id) ON DELETE CASCADE,
    work_id text NOT NULL,
    keep_book_id text NOT NULL,
    reason text NOT NULL
        CHECK (reason IN ('extra_edition', 'uncombined_duplicate')),
    entered_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP(2)
);

COMMENT ON TABLE public.edition_exclusions IS
    'Books to exclude so one edition per Goodreads work (alexandria.sim_books_url_id) remains. '
    'Built by scripts/analysis/edition_exclusions.py; keep_book_id is the kept edition.';
