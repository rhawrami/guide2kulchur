-- RAN:
    -- THU Nov 26 2026

-- User re-pull tables (2026). false_dmitry keeps its existing columns; re-pulled users get their
-- legacy fields refreshed in place (its updated_at trigger marks them) plus the rows below.
-- Every table is keyed to false_dmitry and cascades with it. Book IDs are NOT foreign keys:
-- users reference editions and post-cutoff books that alexandria does not hold (see book_stubs).
-- Timestamps parsed from pages are naive: Goodreads does not state their time zone.
-- Rollback: DROP TABLE public.user_year_books, public.user_book_events, public.user_profiles,
--           public.book_stubs;

-- One row per re-pulled user: profile fields the legacy parser never kept.
CREATE TABLE public.user_profiles (
    user_id text PRIMARY KEY REFERENCES public.false_dmitry (user_id) ON DELETE CASCADE,
    fetched_at timestamp with time zone NOT NULL,
    handle text,
    location text,                      -- free text from the page title, e.g. 'Oak Park, IL'
    total_books integer CHECK (total_books >= 0),
    shelves jsonb,                      -- [{"name", "count", "exclusive"}], all shelves with counts
    featured_shelf text,
    challenge_year smallint,
    challenge_read integer CHECK (challenge_read >= 0),
    challenge_goal integer CHECK (challenge_goal >= 0),
    is_librarian boolean NOT NULL DEFAULT false,
    ranks jsonb,                        -- [{"rank", "list"}], e.g. #31 best reviewers
    rating_dist integer[] CHECK (rating_dist IS NULL OR cardinality(rating_dist) = 5),  -- 1..5 stars
    group_ids text[],
    friends_sample jsonb,               -- [{"id", "books", "friends"}]
    quotes jsonb,                       -- [{"id", "author_id", "work_id", "likes", "tags"}]; text stays in false_dmitry
    entered_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP(2)
);

-- Recent Updates feed: one row per Goodreads update (the update ID makes re-pulls idempotent).
CREATE TABLE public.user_book_events (
    update_id text PRIMARY KEY,
    user_id text NOT NULL REFERENCES public.false_dmitry (user_id) ON DELETE CASCADE,
    event_at timestamp without time zone,
    action text NOT NULL CHECK (action IN ('rated', 'currently_reading', 'started', 'finished', 'read',
        'want_to_read', 'progress', 'reviewed', 'joined_group', 'other')),
    book_id text,
    author_id text,
    stars real CHECK (stars IS NULL OR (stars >= 0.5 AND stars <= 5)),
    progress_page integer CHECK (progress_page >= 0),
    progress_percent smallint CHECK (progress_percent BETWEEN 0 AND 100),
    group_id text,
    has_text boolean NOT NULL DEFAULT false,
    fetched_at timestamp with time zone NOT NULL,
    entered_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP(2)
);
CREATE INDEX user_book_events_user_id ON public.user_book_events (user_id);
CREATE INDEX user_book_events_book_id ON public.user_book_events (book_id) WHERE book_id IS NOT NULL;

-- Year in Books: one row per user and year; book IDs in page order (Goodreads shows ~100 at most,
-- so cardinality(book_ids) < books_read marks a truncated year).
CREATE TABLE public.user_year_books (
    user_id text NOT NULL REFERENCES public.false_dmitry (user_id) ON DELETE CASCADE,
    year smallint NOT NULL CHECK (year BETWEEN 2006 AND 2100),
    books_read integer CHECK (books_read >= 0),
    pages_read integer CHECK (pages_read >= 0),
    avg_rating real CHECK (avg_rating IS NULL OR (avg_rating >= 0 AND avg_rating <= 5)),
    book_ids text[] NOT NULL,
    fetched_at timestamp with time zone NOT NULL,
    entered_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP(2),
    PRIMARY KEY (user_id, year)
);

-- Minimal metadata for books seen in user data but absent from alexandria (other editions,
-- post-cutoff releases). Filled from the cards already on user pages; no extra requests.
CREATE TABLE public.book_stubs (
    book_id text PRIMARY KEY,
    title text,
    author_id text,
    author_name text,
    first_seen_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP(2)
);
