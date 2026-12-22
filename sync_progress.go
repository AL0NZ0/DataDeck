package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"syscall"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mattn/go-sqlite3"
)

// Rows counts successful batches in the current attempt, not committed rows.
// A nil Total means that the consistent snapshot is still being counted.
type copyProgress struct {
	Stage      string `json:"stage"`
	Table      string `json:"table"`
	Index      int    `json:"index"`
	Rows       int64  `json:"rows"`
	Total      *int64 `json:"total,omitempty"`
	TableRows  int64  `json:"tableRows"`
	TableTotal int64  `json:"tableTotal"`
}

var (
	errUnknownSyncCommit   = errors.New("目标事务提交状态未知，请核查数据后再试，游标未推进")
	errUnknownSyncRollback = errors.New("目标事务回滚未获确认，请核查数据后再试，游标未推进")
)

func unknownSyncCommit(err error) bool   { return errors.Is(err, errUnknownSyncCommit) }
func unknownSyncRollback(err error) bool { return errors.Is(err, errUnknownSyncRollback) }

type temporarySyncFailure struct{ message string }

func (err *temporarySyncFailure) Error() string { return err.message }

// Do not wrap driver errors: SQL, connection parameters or row values must
// never appear in the task record. Preserve only the retry classification.
func syncFailure(message string, cause error) error {
	if unknownSyncCommit(cause) {
		return errUnknownSyncCommit
	}
	if unknownSyncRollback(cause) {
		return errUnknownSyncRollback
	}
	if retryableSyncError(cause) {
		return &temporarySyncFailure{message}
	}
	return errors.New(message)
}

func retryableSyncError(err error) bool {
	if err == nil || unknownSyncCommit(err) || unknownSyncRollback(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var temporary *temporarySyncFailure
	if errors.As(err, &temporary) {
		return true
	}
	var my *mysql.MySQLError
	if errors.As(err, &my) {
		switch my.Number {
		case 1040, 1205, 1213, 2006, 2013, 3572: // connections, locks, lost server
			return true
		}
		return false
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "40001", "40P01", "55P03", // serialization, deadlock, lock contention
			"08001", "08003", "08006", "53300", "57P01", "57P02", "57P03":
			return true
		}
		return false
	}
	var sqlite sqlite3.Error
	if errors.As(err, &sqlite) {
		return sqlite.Code == sqlite3.ErrBusy || sqlite.Code == sqlite3.ErrLocked
	}
	var network net.Error
	return (errors.As(err, &network) && network.Timeout()) ||
		errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ETIMEDOUT) || errors.Is(err, syscall.EPIPE)
}
