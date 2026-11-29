package main

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"regexp"
)

// The observer never writes an IP address to its data. Session rows carry a pseudonym instead: the first
// 8 bytes of HMAC-SHA256 of the address under a secret key, stored in <data_root>/state/ipkey and never
// shared. The same address always gets the same pseudonym, so sessions of one host can still be linked.
// Whoever holds the key can check whether a known address occurs in the data; the data alone do not
// reveal any address.

type pseudonymizer struct {
	key []byte
}

func loadOrCreateIPKey(path string) (*pseudonymizer, error) {
	key, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, key, 0o600); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if len(key) < 16 {
		return nil, errors.New(path + ": key too short")
	}
	return &pseudonymizer{key: key}, nil
}

// IP returns the pseudonym of an address. Equal addresses in different notations (an IPv4 address and
// its IPv4-mapped IPv6 form) get the same pseudonym; a string that is no address is pseudonymized as is.
func (p *pseudonymizer) IP(addr string) string {
	if addr == "" {
		return ""
	}
	if ip := net.ParseIP(addr); ip != nil {
		addr = ip.String()
	}
	m := hmac.New(sha256.New, p.key)
	m.Write([]byte(addr))
	return hex.EncodeToString(m.Sum(nil)[:8])
}

// candidates for addresses in free text, such as "write tcp 192.0.2.1:30303->198.51.100.7:4711: broken pipe";
// only matches that parse as an IP address are replaced
var addrInText = regexp.MustCompile(`(?:\d{1,3}\.){3}\d{1,3}|(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}`)

// Text replaces every IP address in s by its pseudonym, for error messages and disconnect reasons.
func (p *pseudonymizer) Text(s string) string {
	return addrInText.ReplaceAllStringFunc(s, func(m string) string {
		if net.ParseIP(m) == nil {
			return m
		}
		return p.IP(m)
	})
}
