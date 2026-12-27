//go:build mysql && faultinject

package mysql

import (
	t "github.com/tinode/chat/server/store/types"
	"testing"
	"time"
)

func TestNotificationCommitFailures(test *testing.T) {
	a := messageDB(test)
	m := notificationPair(test, a)
	a.ConfigureNotifications(func() bool { return true }, time.Hour)
	for i, prefix := range []string{"FAULTprecommit-", "FAULTcommiterr-", "FAULTlost-"} {
		k := t.MessageDedupKey{ID: prefix + a.dbName}
		_, err := a.MessageSaveTransactional(m, nil, false, k)
		if (err == nil) != (i == 1) {
			test.Fatal(i, err)
		}
		var count int
		if err := a.db.Get(&count, "SELECT COUNT(*) FROM notify_outbox"); err != nil || count != i+btoi(i != 0) {
			test.Fatal(i, count, err)
		}
		r, err := a.MessageSaveTransactional(m, nil, false, k)
		if err != nil || r.Duplicate != (i != 0) {
			test.Fatal(i, r, err)
		}
		if err := a.db.Get(&count, "SELECT COUNT(*) FROM notify_outbox"); err != nil || count != i+1 {
			test.Fatal(count, err)
		}
	}
}
func btoi(v bool) int {
	if v {
		return 1
	}
	return 0
}
