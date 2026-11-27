-- RAN:
    -- FRI Nov 27 2026

-- Recent Updates actions seen in the 2026-11-26 re-pull pilot that were stored as 'other':
-- "did not finish", "entered a giveaway", "voted for <book> as Readers' Favorite ..." (Choice Awards).
-- Widens the CHECK only; existing rows stay valid. Pilot rows already stored as 'other' are not
-- reclassified (their phrases were not stored).
-- Rollback (only while no row uses the new values):
--   ALTER TABLE public.user_book_events DROP CONSTRAINT user_book_events_action_check,
--     ADD CONSTRAINT user_book_events_action_check CHECK (action IN ('rated', 'currently_reading',
--     'started', 'finished', 'read', 'want_to_read', 'progress', 'reviewed', 'joined_group', 'other'));

ALTER TABLE public.user_book_events
    DROP CONSTRAINT user_book_events_action_check,
    ADD CONSTRAINT user_book_events_action_check CHECK (action IN ('rated', 'currently_reading', 'started',
        'finished', 'read', 'want_to_read', 'progress', 'reviewed', 'joined_group', 'did_not_finish',
        'entered_giveaway', 'voted', 'other'));
