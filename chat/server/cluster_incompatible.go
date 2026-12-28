//go:build incompatible

package main

// Negative control for mixed-version acceptance tests.
func init() { clusterMinimum = 2 }
