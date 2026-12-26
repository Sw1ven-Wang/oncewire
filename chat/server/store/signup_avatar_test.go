package store

import (
	"testing"

	"github.com/tinode/chat/server/store/types"
)

type claimAdapter struct {
	attachmentAdapter
	claimed []types.Uid
}

func (a *claimAdapter) FileClaimAvatar(uid, fid types.Uid) (bool, error) {
	a.claimed = append(a.claimed, uid, fid)
	return true, nil
}

func TestSignupAvatarClaim(t *testing.T) {
	oldAdapter, oldMedia := adp, mediaHandler
	t.Cleanup(func() { adp, mediaHandler = oldAdapter, oldMedia })
	a := &claimAdapter{}
	adp, mediaHandler = a, attachmentMedia{}
	ref, other := types.Uid(9).String(), types.Uid(10).String()
	photo := map[string]any{"photo": map[string]any{"ref": ref}}
	for _, tc := range []struct {
		name    string
		public  any
		urls    []string
		claimed bool
	}{
		{"declared avatar", photo, []string{other, ref}, true},
		{"declared only", nil, []string{ref}, false},
		{"avatar not declared", photo, []string{other}, false},
	} {
		a.claimed, a.linked = nil, nil
		if err := LinkSignupAvatar(types.Uid(5), types.ZeroUid, tc.public, tc.urls); err != nil || a.linked != nil {
			t.Fatalf("%s: linked %v err %v", tc.name, a.linked, err)
		}
		if got := len(a.claimed) == 2 && a.claimed[0] == 5 && a.claimed[1] == 9; got != tc.claimed || !tc.claimed && a.claimed != nil {
			t.Errorf("%s: claimed %v", tc.name, a.claimed)
		}
	}
	// The creator's own upload keeps using the ordinary rule.
	a.claimed = nil
	if err := LinkSignupAvatar(types.Uid(5), types.Uid(1), photo, []string{ref}); err != nil || len(a.linked) != 1 || a.claimed != nil {
		t.Fatalf("own upload: linked %v claimed %v err %v", a.linked, a.claimed, err)
	}
	// Other entry points never claim, even for an anonymous actor.
	a.linked = nil
	for _, topic := range []string{"grpTest", types.Uid(5).UserId()} {
		if err := LinkProfileAttachments(topic, types.ZeroUid, photo, []string{ref}); err != nil || a.linked != nil || a.claimed != nil {
			t.Fatalf("%s: linked %v claimed %v err %v", topic, a.linked, a.claimed, err)
		}
	}
	// Adapters that cannot check and link atomically fail closed.
	plain := &attachmentAdapter{}
	adp = plain
	if err := LinkSignupAvatar(types.Uid(5), types.ZeroUid, photo, []string{ref}); err != nil || plain.linked != nil {
		t.Fatalf("unsupported adapter: linked %v err %v", plain.linked, err)
	}
}
