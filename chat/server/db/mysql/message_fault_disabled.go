//go:build mysql && !faultinject

package mysql

func beforeMessageCommit(string) error { return nil }
func afterMessageCommit(string) error  { return nil }
func verifyMessageFault(string) error   { return nil }
