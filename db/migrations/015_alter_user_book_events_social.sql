-- RAN:
    -- FRI Nov 27 2026

-- Recent Updates actions seen in the first 16k users of the 2026-11-27 full re-pull that were
-- stored as 'other' (about 7% of events): likes of others' reviews/status updates/quotes, comments,
-- follows, new friends, shared highlights/quotes, status updates, and "marked as <custom shelf>".
-- "is finished with" / "is starting" / "is reading" map to the existing finished/started/
-- currently_reading values in the parser, so they need no new value here.
-- Adds a nullable `shelf` column for "marked as <shelf>" (metadata-only change; no rewrite).
-- Widens the CHECK only; existing rows stay valid. Rows already stored as 'other' are not
-- reclassified (their phrases were not stored).
-- Rollback (only while no row uses the new values):
--   ALTER TABLE public.user_book_events DROP COLUMN shelf, DROP CONSTRAINT user_book_events_action_check,
--     ADD CONSTRAINT user_book_events_action_check CHECK (action IN ('rated', 'currently_reading',
--     'started', 'finished', 'read', 'want_to_read', 'progress', 'reviewed', 'joined_group',
--     'did_not_finish', 'entered_giveaway', 'voted', 'other'));

ALTER TABLE public.user_book_events
    ADD COLUMN shelf text,
    DROP CONSTRAINT user_book_events_action_check,
    ADD CONSTRAINT user_book_events_action_check CHECK (action IN ('rated', 'currently_reading', 'started',
        'finished', 'read', 'want_to_read', 'progress', 'reviewed', 'joined_group', 'did_not_finish',
        'entered_giveaway', 'voted', 'shelved', 'liked_review', 'liked_status', 'liked_quote', 'commented',
        'followed', 'friended', 'shared_highlights', 'shared_quote', 'status_update', 'other'));
