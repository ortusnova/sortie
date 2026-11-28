-- Migration 1023 (fork range): the comments Sortie owes a tracker mirror
--
-- One row per mirror and comment: a comment Sortie posted in the tracker,
-- a person's decision record, or the note that a story left the plan.
-- mirror is the SHA-256 of the mirror's kind, endpoint and project. seq
-- orders a mirror's comments as the mirror found them. status is owed
-- until the mirror's post starts, posting while it runs, and posted once it
-- succeeded. A posting row left by a crash is settled by reading the
-- mirror issue's comments for body. A row stays after it is posted, so the
-- comment is never posted twice.
--
-- mirror_baselines marks a mirror whose first pass recorded what already
-- existed as posted, without posting it.

CREATE TABLE mirror_comments (
    mirror      TEXT    NOT NULL,
    comment_key TEXT    NOT NULL,
    plan_key    TEXT    NOT NULL,
    seq         INTEGER NOT NULL,
    body        TEXT    NOT NULL,
    status      TEXT    NOT NULL CHECK (status IN ('owed', 'posting', 'posted')),
    updated_at  TEXT    NOT NULL,
    PRIMARY KEY (mirror, comment_key)
);

CREATE INDEX mirror_comments_unposted
    ON mirror_comments (mirror, plan_key, seq) WHERE status <> 'posted';

CREATE TABLE mirror_baselines (
    mirror     TEXT PRIMARY KEY,
    created_at TEXT NOT NULL
);
