// Package e2e is the isolated black-box acceptance suite for gotron.
//
// This is a separate Go module (e2e/go.mod) so the root gotron module
// stays 100% free of any tronlib dependency: tronlib v2 is imported here
// only, as the real-world client oracle, against real gotron.Node
// instances bound to ephemeral loopback ports.
package e2e
