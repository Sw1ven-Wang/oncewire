//go:build mysql

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/tinode/chat/server/store"
	t "github.com/tinode/chat/server/store/types"
)

const createChunkUploadsTable = `CREATE TABLE IF NOT EXISTS chunkuploads(
	id         CHAR(11) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	userid     BIGINT NOT NULL,
	clientkey  VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	topic      CHAR(25) NOT NULL,
	name       VARCHAR(255) NOT NULL,
	mimetype   VARCHAR(255) NOT NULL,
	size       BIGINT NOT NULL,
	chunksize  BIGINT NOT NULL,
	chunks     INT NOT NULL,
	sha256     CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	state      VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	fileid     BIGINT DEFAULT NULL,
	fileurl    VARCHAR(512) DEFAULT NULL,
	mergeepoch INT NOT NULL DEFAULT 0,
	mergeuntil DATETIME(3) DEFAULT NULL,
	createdat  DATETIME(3) NOT NULL,
	updatedat  DATETIME(3) NOT NULL,
	expiresat  DATETIME(3) NOT NULL,
	PRIMARY KEY(id),
	UNIQUE INDEX chunkuploads_userid_clientkey(userid, clientkey),
	INDEX chunkuploads_userid_state_expiresat(userid, state, expiresat),
	INDEX chunkuploads_state_expiresat(state, expiresat),
	FOREIGN KEY(userid) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB`

const createChunkPartsTable = `CREATE TABLE IF NOT EXISTS chunkparts(
	uploadid  CHAR(11) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	chunkidx  INT NOT NULL,
	size      BIGINT NOT NULL,
	sha256    CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	createdat DATETIME(3) NOT NULL,
	PRIMARY KEY(uploadid, chunkidx),
	FOREIGN KEY(uploadid) REFERENCES chunkuploads(id) ON DELETE CASCADE
) ENGINE=InnoDB`

const topicWriteQuery = `SELECT EXISTS(
	SELECT 1 FROM topics t
	JOIN subscriptions s ON s.topic = t.name
	WHERE t.name = ?
		AND t.state = ?
		AND s.userid = ?
		AND s.deletedat IS NULL
		AND INSTR(s.modewant, 'J') AND INSTR(s.modegiven, 'J')
		AND INSTR(s.modewant, 'W') AND INSTR(s.modegiven, 'W')
		AND (LEFT(t.name, 3) <> 'grp' OR (INSTR(s.modewant, 'R') AND INSTR(s.modegiven, 'R')))
)`

const selectChunkUploadCols = `id, userid, clientkey, topic, name, mimetype, size, chunksize, chunks, sha256,
	state, fileid, fileurl, mergeepoch, mergeuntil, createdat, updatedat, expiresat`

// An unfinished upload may be replaced by a new one after this time without activity.
const chunkedIdle = 10 * time.Minute

type chunkRowScanner interface {
	Scan(dest ...any) error
}

func scanChunkUpload(row chunkRowScanner) (*t.ChunkedUpload, error) {
	var u t.ChunkedUpload
	var uid int64
	var fileID sql.NullInt64
	var fileURL sql.NullString
	var mergeUntil sql.NullTime
	err := row.Scan(
		&u.Id, &uid, &u.ClientKey, &u.Topic, &u.Name, &u.MimeType,
		&u.Size, &u.ChunkSize, &u.Chunks, &u.SHA256,
		&u.State, &fileID, &fileURL, &u.MergeEpoch, &mergeUntil,
		&u.CreatedAt, &u.UpdatedAt, &u.ExpiresAt,
	)
	if err != nil {
		return nil, err
	}
	u.UserId = store.EncodeUid(uid)
	if fileID.Valid && fileID.Int64 != 0 {
		u.FileId = store.EncodeUid(fileID.Int64)
	}
	if fileURL.Valid {
		u.FileURL = fileURL.String
	}
	if mergeUntil.Valid {
		u.MergeUntil = mergeUntil.Time
	}
	u.Received = []int{}
	return &u, nil
}

type chunkQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func loadChunkReceived(ctx context.Context, q chunkQueryer, uploadID string) ([]int, error) {
	rows, err := q.QueryContext(ctx, "SELECT chunkidx FROM chunkparts WHERE uploadid=? ORDER BY chunkidx ASC", uploadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	received := []int{}
	for rows.Next() {
		var idx int
		if err := rows.Scan(&idx); err != nil {
			return nil, err
		}
		received = append(received, idx)
	}
	return received, rows.Err()
}

func loadChunkParts(ctx context.Context, q chunkQueryer, uploadID string) ([]t.ChunkPart, error) {
	rows, err := q.QueryContext(ctx, "SELECT uploadid, chunkidx, size, sha256, createdat FROM chunkparts WHERE uploadid=? ORDER BY chunkidx ASC", uploadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var parts []t.ChunkPart
	for rows.Next() {
		var p t.ChunkPart
		if err := rows.Scan(&p.UploadId, &p.ChunkIdx, &p.Size, &p.SHA256, &p.CreatedAt); err != nil {
			return nil, err
		}
		parts = append(parts, p)
	}
	return parts, rows.Err()
}

func computeMissingChunks(total int, parts []t.ChunkPart) []int {
	present := make([]bool, total)
	for _, p := range parts {
		if p.ChunkIdx >= 0 && p.ChunkIdx < total {
			present[p.ChunkIdx] = true
		}
	}
	var missing []int
	for i := 0; i < total; i++ {
		if !present[i] {
			missing = append(missing, i)
		}
	}
	return missing
}

// CanWriteTopic reports whether uid currently has permission to publish to canonical topic.
func (a *adapter) CanWriteTopic(uid t.Uid, topic string) (bool, error) {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	var ok bool
	err := a.db.GetContext(ctx, &ok, topicWriteQuery, topic, int(t.StateOK), store.DecodeUid(uid))
	return ok, err
}

// ChunkedCreate creates a new upload session or returns the idempotent existing one for (uid, clientkey).
func (a *adapter) ChunkedCreate(u *t.ChunkedUpload, quota t.ChunkedQuota) (*t.ChunkedUpload, bool, error) {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()

	userID := store.DecodeUid(u.UserId)
	var lockedUser int64
	if err := tx.QueryRowContext(ctx, "SELECT id FROM users WHERE id=? FOR UPDATE", userID).Scan(&lockedUser); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, t.ErrUserNotFound
		}
		return nil, false, err
	}

	existing, err := scanChunkUpload(tx.QueryRowContext(ctx,
		"SELECT "+selectChunkUploadCols+" FROM chunkuploads WHERE userid=? AND clientkey=?",
		userID, u.ClientKey))
	if err == nil {
		if existing.Topic != u.Topic || existing.Name != u.Name ||
			existing.MimeType != u.MimeType || existing.Size != u.Size ||
			existing.SHA256 != u.SHA256 {
			return nil, false, t.ErrChunkedConflict
		}
		if err := expireUnused(ctx, tx, existing); err != nil {
			return nil, false, err
		}
		existing.Received, err = loadChunkReceived(ctx, tx, existing.Id)
		if err != nil {
			return nil, false, err
		}
		return existing, false, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, false, err
	}

	now := t.TimeNow()
	if quota.MaxSessionsPerUser > 0 || quota.MaxBytesPerUser > 0 {
		var count int
		var totalBytes int64
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*), COALESCE(SUM(size), 0) FROM chunkuploads
			 WHERE userid=? AND state IN (?, ?) AND expiresat > ?`,
			userID, t.ChunkedStateUploading, t.ChunkedStateMerging, now).Scan(&count, &totalBytes); err != nil {
			return nil, false, err
		}
		full := func() bool {
			return (quota.MaxSessionsPerUser > 0 && count >= quota.MaxSessionsPerUser) ||
				(quota.MaxBytesPerUser > 0 && totalBytes+u.Size > quota.MaxBytesPerUser)
		}
		// Closed tabs and logouts leave sessions which the user cannot see or
		// cancel. The oldest idle ones give way to the new upload.
		for full() {
			var id string
			var size int64
			err := tx.QueryRowContext(ctx, `SELECT id, size FROM chunkuploads WHERE userid=? AND state=? AND expiresat > ? AND updatedat < ?
				ORDER BY updatedat LIMIT 1 FOR UPDATE`, userID, t.ChunkedStateUploading, now, now.Add(-chunkedIdle)).Scan(&id, &size)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, false, t.ErrChunkedQuotaExceeded
			} else if err != nil {
				return nil, false, err
			}
			if _, err := tx.ExecContext(ctx, "UPDATE chunkuploads SET state=?, mergeepoch=mergeepoch+1, updatedat=? WHERE id=?",
				t.ChunkedStateExpired, now, id); err != nil {
				return nil, false, err
			}
			count--
			totalBytes -= size
		}
	}

	if u.State == "" {
		u.State = t.ChunkedStateUploading
	}
	if u.CreatedAt.IsZero() {
		u.CreatedAt = now
	}
	if u.UpdatedAt.IsZero() {
		u.UpdatedAt = now
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO chunkuploads(id, userid, clientkey, topic, name, mimetype, size, chunksize, chunks,
		 sha256, state, mergeepoch, createdat, updatedat, expiresat)
		 VALUES(?,?,?,?,?,?,?,?,?,?,?,0,?,?,?)`,
		u.Id, userID, u.ClientKey, u.Topic, u.Name, u.MimeType, u.Size, u.ChunkSize, u.Chunks,
		u.SHA256, u.State, u.CreatedAt, u.UpdatedAt, u.ExpiresAt); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	out := *u
	out.Received = []int{}
	return &out, true, nil
}

// ChunkedGet fetches a session owned by uid (or any owner if uid is zero).
func (a *adapter) ChunkedGet(id string, uid t.Uid) (*t.ChunkedUpload, error) {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	var row *sql.Row
	if uid.IsZero() {
		row = a.db.QueryRowContext(ctx, "SELECT "+selectChunkUploadCols+" FROM chunkuploads WHERE id=?", id)
	} else {
		row = a.db.QueryRowContext(ctx, "SELECT "+selectChunkUploadCols+" FROM chunkuploads WHERE id=? AND userid=?",
			id, store.DecodeUid(uid))
	}
	u, err := scanChunkUpload(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, t.ErrNotFound
		}
		return nil, err
	}
	if err := expireUnused(ctx, a.db, u); err != nil {
		return nil, err
	}
	u.Received, err = loadChunkReceived(ctx, a.db, u.Id)
	if err != nil {
		return nil, err
	}
	return u, nil
}

// ChunkedPutPart commits a validated chunk to the database and extends session expiration.
func (a *adapter) ChunkedPutPart(id string, uid t.Uid, part *t.ChunkPart, newExpiresAt time.Time) (*t.ChunkedUpload, bool, error) {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()

	u, err := scanChunkUpload(tx.QueryRowContext(ctx,
		"SELECT "+selectChunkUploadCols+" FROM chunkuploads WHERE id=? FOR UPDATE", id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, t.ErrNotFound
		}
		return nil, false, err
	}
	if u.UserId != uid {
		return nil, false, t.ErrNotFound
	}
	now := t.TimeNow()
	if u.State == t.ChunkedStateExpired || (u.State == t.ChunkedStateUploading && !u.ExpiresAt.After(now)) {
		return nil, false, t.ErrChunkedExpired
	}
	if u.State != t.ChunkedStateUploading {
		return nil, false, t.ErrChunkedConflict
	}

	var existingSize int64
	var existingSHA string
	dup := false
	err = tx.QueryRowContext(ctx,
		"SELECT size, sha256 FROM chunkparts WHERE uploadid=? AND chunkidx=?",
		id, part.ChunkIdx).Scan(&existingSize, &existingSHA)
	if err == nil {
		if existingSize != part.Size || existingSHA != part.SHA256 {
			return nil, false, t.ErrChunkedConflict
		}
		dup = true
	} else if errors.Is(err, sql.ErrNoRows) {
		createdAt := part.CreatedAt
		if createdAt.IsZero() {
			createdAt = now
		}
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO chunkparts(uploadid, chunkidx, size, sha256, createdat) VALUES(?,?,?,?,?)",
			id, part.ChunkIdx, part.Size, part.SHA256, createdAt); err != nil {
			return nil, false, err
		}
	} else {
		return nil, false, err
	}

	if _, err := tx.ExecContext(ctx,
		"UPDATE chunkuploads SET updatedat=?, expiresat=? WHERE id=?",
		now, newExpiresAt, id); err != nil {
		return nil, false, err
	}
	u.UpdatedAt = now
	u.ExpiresAt = newExpiresAt
	u.Received, err = loadChunkReceived(ctx, tx, id)
	if err != nil {
		return nil, false, err
	}
	return u, dup, tx.Commit()
}

// ChunkedClaimMerge uses a DB state transition to elect at most one active merger per session.
func (a *adapter) ChunkedClaimMerge(id string, uid t.Uid, leaseDuration time.Duration) (*t.ChunkedClaimResult, error) {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	u, err := scanChunkUpload(tx.QueryRowContext(ctx,
		"SELECT "+selectChunkUploadCols+" FROM chunkuploads WHERE id=? FOR UPDATE", id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, t.ErrNotFound
		}
		return nil, err
	}
	if u.UserId != uid {
		return nil, t.ErrNotFound
	}
	if err := expireUnused(ctx, tx, u); err != nil {
		return nil, err
	}

	now := t.TimeNow()
	switch u.State {
	case t.ChunkedStateCompleted:
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return &t.ChunkedClaimResult{Upload: u, AlreadyCompleted: true}, nil
	case t.ChunkedStateCancelled, t.ChunkedStateFailed:
		return nil, t.ErrChunkedConflict
	case t.ChunkedStateExpired:
		return nil, t.ErrChunkedExpired
	case t.ChunkedStateUploading:
		if !u.ExpiresAt.After(now) {
			return nil, t.ErrChunkedExpired
		}
	case t.ChunkedStateMerging:
		if u.MergeUntil.After(now) {
			if err := tx.Commit(); err != nil {
				return nil, err
			}
			return &t.ChunkedClaimResult{Upload: u, InProgress: true}, nil
		}
		// Previous merger lease expired; allow takeover if session itself has not expired.
		if !u.ExpiresAt.After(now) {
			return nil, t.ErrChunkedExpired
		}
	default:
		return nil, t.ErrInternal
	}

	parts, err := loadChunkParts(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	missing := computeMissingChunks(u.Chunks, parts)
	if len(missing) > 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return &t.ChunkedClaimResult{Upload: u, Missing: missing}, nil
	}

	newEpoch := u.MergeEpoch + 1
	leaseUntil := now.Add(leaseDuration)
	if _, err := tx.ExecContext(ctx,
		"UPDATE chunkuploads SET state=?, mergeepoch=?, mergeuntil=?, updatedat=? WHERE id=?",
		t.ChunkedStateMerging, newEpoch, leaseUntil, now, id); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	u.State = t.ChunkedStateMerging
	u.MergeEpoch = newEpoch
	u.MergeUntil = leaseUntil
	u.UpdatedAt = now
	return &t.ChunkedClaimResult{Upload: u, Claimed: true, Parts: parts}, nil
}

// ChunkedRenewMerge extends the merge lease if the caller still owns the merge epoch.
func (a *adapter) ChunkedRenewMerge(id string, epoch int, leaseDuration time.Duration) error {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	now := t.TimeNow()
	res, err := a.db.ExecContext(ctx,
		"UPDATE chunkuploads SET mergeuntil=?, updatedat=? WHERE id=? AND state=? AND mergeepoch=?",
		now.Add(leaseDuration), now, id, t.ChunkedStateMerging, epoch)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return t.ErrChunkedMergeFenceLost
	}
	return nil
}

// ChunkedFinishMerge atomically completes fileuploads and transitions chunkuploads to completed.
func (a *adapter) ChunkedFinishMerge(id string, epoch int, fd *t.FileDef, fileURL string) (*t.ChunkedUpload, error) {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	u, err := scanChunkUpload(tx.QueryRowContext(ctx,
		"SELECT "+selectChunkUploadCols+" FROM chunkuploads WHERE id=? FOR UPDATE", id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, t.ErrNotFound
		}
		return nil, err
	}
	if u.State != t.ChunkedStateMerging || u.MergeEpoch != epoch {
		return u, t.ErrChunkedMergeFenceLost
	}

	now := t.TimeNow()
	fileID := store.DecodeUid(fd.Uid())
	res, err := tx.ExecContext(ctx,
		"UPDATE fileuploads SET updatedat=?, status=?, mimetype=?, size=?, etag=?, location=? WHERE id=?",
		now, t.UploadCompleted, fd.MimeType, fd.Size, fd.ETag, fd.Location, fileID)
	if err != nil {
		return nil, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		return nil, t.ErrNotFound
	}

	if _, err := tx.ExecContext(ctx,
		"UPDATE chunkuploads SET state=?, fileid=?, fileurl=?, mergeuntil=NULL, updatedat=? WHERE id=?",
		t.ChunkedStateCompleted, fileID, fileURL, now, id); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	fd.Status = t.UploadCompleted
	fd.UpdatedAt = now
	u.State = t.ChunkedStateCompleted
	u.FileId = fd.Uid()
	u.FileURL = fileURL
	u.MergeUntil = time.Time{}
	u.UpdatedAt = now
	return u, nil
}

// ChunkedReleaseMerge reverts a merging session back to uploading on transient failure.
func (a *adapter) ChunkedReleaseMerge(id string, epoch int) error {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	_, err := a.db.ExecContext(ctx,
		"UPDATE chunkuploads SET state=?, mergeuntil=NULL, updatedat=? WHERE id=? AND state=? AND mergeepoch=?",
		t.ChunkedStateUploading, t.TimeNow(), id, t.ChunkedStateMerging, epoch)
	return err
}

// ChunkedFailMerge permanently invalidates a session whose merged file failed verification.
func (a *adapter) ChunkedFailMerge(id string, epoch int) error {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	_, err := a.db.ExecContext(ctx,
		"UPDATE chunkuploads SET state=?, mergeuntil=NULL, updatedat=? WHERE id=? AND state=? AND mergeepoch=?",
		t.ChunkedStateFailed, t.TimeNow(), id, t.ChunkedStateMerging, epoch)
	return err
}

// ChunkedDropPart forgets a chunk whose file is lost and lets the session receive it again.
func (a *adapter) ChunkedDropPart(id string, epoch, chunkIdx int) error {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx,
		"UPDATE chunkuploads SET state=?, mergeuntil=NULL, updatedat=? WHERE id=? AND state=? AND mergeepoch=?",
		t.ChunkedStateUploading, t.TimeNow(), id, t.ChunkedStateMerging, epoch)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return t.ErrChunkedMergeFenceLost
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM chunkparts WHERE uploadid=? AND chunkidx=?", id, chunkIdx); err != nil {
		return err
	}
	return tx.Commit()
}

// expireUnused marks a completed session as expired if its file has been
// collected in the meantime because no message refers to it.
func expireUnused(ctx context.Context, q messageQueryer, u *t.ChunkedUpload) error {
	if u.State != t.ChunkedStateCompleted {
		return nil
	}
	var exists bool
	if err := q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM fileuploads WHERE id=?)", store.DecodeUid(u.FileId)).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		u.State = t.ChunkedStateExpired
	}
	return nil
}

// ChunkedCancel cancels an unfinished session; completed sessions return ErrChunkedConflict.
func (a *adapter) ChunkedCancel(id string, uid t.Uid) (*t.ChunkedUpload, error) {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	u, err := scanChunkUpload(tx.QueryRowContext(ctx,
		"SELECT "+selectChunkUploadCols+" FROM chunkuploads WHERE id=? FOR UPDATE", id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, t.ErrNotFound
		}
		return nil, err
	}
	if u.UserId != uid {
		return nil, t.ErrNotFound
	}
	if u.State == t.ChunkedStateCompleted {
		return nil, t.ErrChunkedConflict
	}
	if u.State == t.ChunkedStateCancelled {
		return u, tx.Commit()
	}

	now := t.TimeNow()
	if _, err := tx.ExecContext(ctx,
		"UPDATE chunkuploads SET state=?, mergeepoch=mergeepoch+1, mergeuntil=NULL, updatedat=? WHERE id=?",
		t.ChunkedStateCancelled, now, id); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	u.State = t.ChunkedStateCancelled
	u.MergeEpoch++
	u.MergeUntil = time.Time{}
	u.UpdatedAt = now
	return u, nil
}

// ChunkedGC marks expired sessions, returns terminal session IDs for staging cleanup, and prunes old rows.
func (a *adapter) ChunkedGC(now time.Time, rowRetention time.Duration, limit int) (*t.ChunkedGCResult, error) {
	if limit <= 0 {
		limit = 100
	}
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	res := &t.ChunkedGCResult{}
	seen := make(map[string]struct{})
	addDir := func(id string) {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			res.CleanupDirIDs = append(res.CleanupDirIDs, id)
		}
	}

	// 1. Mark expired active sessions (uploading past expiresat, or abandoned merging past both mergeuntil and expiresat).
	rows, err := tx.QueryContext(ctx,
		`SELECT id FROM chunkuploads
		 WHERE (state=? AND expiresat <= ?)
		    OR (state=? AND mergeuntil <= ? AND expiresat <= ?)
		 LIMIT ? FOR UPDATE SKIP LOCKED`,
		t.ChunkedStateUploading, now, t.ChunkedStateMerging, now, now, limit)
	if err != nil {
		return nil, err
	}
	var expIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		expIDs = append(expIDs, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	for _, id := range expIDs {
		r, err := tx.ExecContext(ctx,
			"UPDATE chunkuploads SET state=?, mergeepoch=mergeepoch+1, mergeuntil=NULL, updatedat=? WHERE id=?",
			t.ChunkedStateExpired, now, id)
		if err != nil {
			return nil, err
		}
		if n, _ := r.RowsAffected(); n > 0 {
			res.ExpiredCount++
			addDir(id)
		}
	}

	// 2. Collect terminal sessions whose staging directories may still exist.
	tRows, err := tx.QueryContext(ctx,
		"SELECT id FROM chunkuploads WHERE state IN (?, ?, ?, ?) LIMIT ?",
		t.ChunkedStateExpired, t.ChunkedStateCancelled, t.ChunkedStateFailed, t.ChunkedStateCompleted, limit)
	if err != nil {
		return nil, err
	}
	for tRows.Next() {
		var id string
		if err := tRows.Scan(&id); err != nil {
			tRows.Close()
			return nil, err
		}
		addDir(id)
	}
	if err := tRows.Err(); err != nil {
		tRows.Close()
		return nil, err
	}
	tRows.Close()

	// 3. Prune old terminal metadata rows (staging files are removed by caller and orphan sweep).
	if rowRetention > 0 {
		cutoff := now.Add(-rowRetention)
		delRes, err := tx.ExecContext(ctx,
			"DELETE FROM chunkuploads WHERE state IN (?, ?, ?, ?) AND updatedat < ? LIMIT ?",
			t.ChunkedStateExpired, t.ChunkedStateCancelled, t.ChunkedStateFailed, t.ChunkedStateCompleted, cutoff, limit)
		if err != nil {
			return nil, err
		}
		if n, _ := delRes.RowsAffected(); n > 0 {
			res.PrunedRows = int(n)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}

// ChunkedInspectSession returns session state and committed parts for disk orphan GC.
func (a *adapter) ChunkedInspectSession(id string) (*t.ChunkedUpload, []t.ChunkPart, error) {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	u, err := scanChunkUpload(a.db.QueryRowContext(ctx,
		"SELECT "+selectChunkUploadCols+" FROM chunkuploads WHERE id=?", id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	parts, err := loadChunkParts(ctx, a.db, id)
	if err != nil {
		return nil, nil, err
	}
	return u, parts, nil
}
