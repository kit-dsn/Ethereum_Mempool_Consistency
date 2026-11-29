package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPseudonym(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "ipkey")
	p, err := loadOrCreateIPKey(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("key file: %v %v", fi, err)
	}
	again, err := loadOrCreateIPKey(path)
	if err != nil {
		t.Fatal(err)
	}

	// addresses from the documentation ranges (RFC 5737, RFC 3849)
	a := p.IP("192.0.2.7")
	if len(a) != 16 || strings.Contains(a, "192") {
		t.Fatalf("pseudonym %q", a)
	}
	if again.IP("192.0.2.7") != a {
		t.Error("the stored key must give the same pseudonym")
	}
	if p.IP("::ffff:192.0.2.7") != a {
		t.Error("IPv4-mapped form must give the same pseudonym")
	}
	if p.IP("192.0.2.8") == a {
		t.Error("different addresses must differ")
	}
	if p.IP("") != "" {
		t.Error("no address, no pseudonym")
	}

	in := "write tcp 192.0.2.7:44290->198.51.100.9:30303: write: broken pipe"
	want := "write tcp " + a + ":44290->" + p.IP("198.51.100.9") + ":30303: write: broken pipe"
	if got := p.Text(in); got != want {
		t.Errorf("Text(%q) = %q", in, got)
	}
	v6 := "dial tcp [2001:db8::1]:30303: i/o timeout"
	if got := p.Text(v6); strings.Contains(got, "2001:db8") || !strings.Contains(got, p.IP("2001:db8::1")) {
		t.Errorf("Text(%q) = %q", v6, got)
	}
	for _, s := range []string{"read timeout", "status timeout at 12:34:56", "Geth/v1.17.10-stable", "useless peer"} {
		if got := p.Text(s); got != s {
			t.Errorf("Text(%q) = %q, want unchanged", s, got)
		}
	}
}
