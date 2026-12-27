//go:build !faultinject

package main

import "github.com/tinode/chat/server/notify"

func testNotificationSender() notify.Sender { return nil }
func notificationHooks() notify.Hooks       { return notify.Hooks{} }
func startNotificationFixture() bool        { return false }
func registerOldNotificationFixture()       {}
