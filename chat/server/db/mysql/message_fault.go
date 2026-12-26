//go:build mysql && faultinject

package mysql

import (
	"errors"
	"os"
	"strings"
	"sync"
)

var messageFaults sync.Map

func firstMessageFault(id string) bool {
	_, used := messageFaults.LoadOrStore(id, struct{}{})
	return !used
}

func beforeMessageCommit(id string) error {
	if strings.HasPrefix(id, "FAULTprecommit-") && firstMessageFault(id) {
		return errors.New("injected failure before message commit")
	}
	return nil
}

func afterMessageCommit(id string) error {
	switch {
	case strings.HasPrefix(id, "FAULTexit-") && firstMessageFault(id):
		os.Exit(3)
	case strings.HasPrefix(id, "FAULTcommiterr-") && firstMessageFault(id):
		return errors.New("injected lost message commit response")
	}
	return nil
}
