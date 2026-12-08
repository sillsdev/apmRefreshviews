er-- Run manually in each environment before deploying deletion-tracking changes.

-- Adjust column types if vwmpublished uses different types than bigint.

-- Snapshot stores COALESCE(bookid/movementid, 0); 0 means NULL in vwmpublished.



-- Staging: keys and visibility flags present before this refresh

CREATE TABLE IF NOT EXISTS vwmpublished_snapshot (

  refresh_id     integer NOT NULL REFERENCES mviewrefresh(id),

  bid            bigint NOT NULL,

  book           varchar NOT NULL,

  bookid         bigint NOT NULL,

  startchapter  integer NOT NULL,

  endchapter    integer NOT NULL,

  movementid     bigint NOT NULL,

  sectionid      bigint NOT NULL,

  passageid      bigint NOT NULL,

  passagetype    varchar NOT NULL,

  ispublic       boolean NOT NULL,

  isbeta         boolean NOT NULL,

  isobthelps     boolean NOT NULL,

  PRIMARY KEY (refresh_id, bid, book, bookid, movementid, sectionid, passageid, passagetype)

);



-- Permanent audit of summarized deletions after refresh.

-- Rollup NULL pattern: bid/book/chapter rows clear lower keys; movement has movementid only;
-- section has movementid+sectionid; passage has chapter+movementid+sectionid+passageid+passagetype.

-- visibility: public | beta | obthelps (which channel lost this content).

CREATE TABLE IF NOT EXISTS vwmpublished_deleted (

  id           bigserial PRIMARY KEY,

  refresh_id   integer NOT NULL REFERENCES mviewrefresh(id),

  bid          bigint NOT NULL,

  book         varchar,

  bookid       bigint,

  chapter      integer,

  movementid   bigint,

  sectionid    bigint,

  passageid    bigint,

  passagetype  varchar,

  visibility   varchar NOT NULL,

  deleted_at   timestamptz NOT NULL DEFAULT clock_timestamp()

);



CREATE INDEX IF NOT EXISTS vwmpublished_deleted_refresh_id_idx

  ON vwmpublished_deleted (refresh_id);



CREATE INDEX IF NOT EXISTS vwmpublished_deleted_visibility_idx

  ON vwmpublished_deleted (visibility);



-- Migration: ALTER TABLE vwmpublished_deleted ADD COLUMN IF NOT EXISTS chapter integer;


