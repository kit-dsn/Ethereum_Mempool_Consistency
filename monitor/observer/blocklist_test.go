package main

import (
	"net/netip"
	"os"
	"path/filepath"
	"testing"
)

func TestBlocklist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "blocklist.txt")
	// documentation addresses (RFC 5737, RFC 3849), their direct neighbours and well-known addresses; no measured nodes
	text := "# comment\n192.0.2.7\n\n198.51.100.0/24  # a network\n::ffff:203.0.113.9\n2001:db8::/48\n"
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	blocked, err := loadBlocklist(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocked) != 4 {
		t.Fatalf("want 4 entries, got %v", blocked)
	}
	nl := allowedNets(blocked)
	for _, s := range []string{"192.0.2.7", "198.51.100.0", "198.51.100.255", "203.0.113.9", "2001:db8::1", "2001:db8:0:ffff::1"} {
		if nl.ContainsAddr(netip.MustParseAddr(s)) {
			t.Errorf("%s is blocked but allowed", s)
		}
	}
	for _, s := range []string{"192.0.2.6", "192.0.2.8", "198.51.99.255", "198.51.101.0", "203.0.113.8", "8.8.8.8",
		"0.0.0.0", "255.255.255.255", "127.0.0.1", "2001:db8:1::1", "::1", "ffff::1"} {
		if !nl.ContainsAddr(netip.MustParseAddr(s)) {
			t.Errorf("%s is not blocked but not allowed", s)
		}
	}
	// a missing file blocks nothing; an invalid line is an error
	if b, err := loadBlocklist(filepath.Join(t.TempDir(), "none")); err != nil || b != nil {
		t.Errorf("missing file: %v %v", b, err)
	}
	os.WriteFile(path, []byte("192.0.2.300\n"), 0o644)
	if _, err := loadBlocklist(path); err == nil {
		t.Error("invalid address accepted")
	}
	if n := len(allowedNets(nil)); n != 2 {
		t.Errorf("empty blocklist: want 2 networks, got %d", n)
	}
}
