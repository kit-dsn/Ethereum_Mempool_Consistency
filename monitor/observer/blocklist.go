package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"strings"

	"github.com/ethereum/go-ethereum/p2p/netutil"
)

// The blocklist holds IP addresses and networks that the observer never contacts: no dial, no inbound connection
// and no discovery entry learned from other nodes (it still answers their discovery pings). It is read once at
// start from blocklist.txt in the repository root, one address or CIDR network per line, # starts a comment.
// The crawler containers read the same file (crawler/common/blocklist.py). A missing file blocks nothing.

// loadBlocklist reads the blocked networks from path; a missing file gives an empty list.
func loadBlocklist(path string) ([]netip.Prefix, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []netip.Prefix
	for i, line := range strings.Split(string(data), "\n") {
		if j := strings.IndexByte(line, '#'); j >= 0 {
			line = line[:j]
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var p netip.Prefix
		if strings.Contains(line, "/") {
			p, err = netip.ParsePrefix(line)
		} else {
			var a netip.Addr
			if a, err = netip.ParseAddr(line); err == nil {
				p = netip.PrefixFrom(a, a.BitLen())
			}
		}
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, i+1, err)
		}
		if a := p.Addr(); a.Is4In6() && p.Bits() >= 96 { // ::ffff:a.b.c.d/n is the IPv4 network a.b.c.d/(n-96)
			p = netip.PrefixFrom(a.Unmap(), p.Bits()-96)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

// allowedNets returns networks that together cover every IPv4 and IPv6 address outside the blocked networks.
// go-ethereum's p2p.Config.NetRestrict is an allowlist (dial, inbound connections, discovery), so the observer
// passes this complement.
func allowedNets(blocked []netip.Prefix) netutil.Netlist {
	todo := []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0"), netip.MustParsePrefix("::/0")}
	var out netutil.Netlist
	for len(todo) > 0 {
		p := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		inside, partly := false, false
		for _, b := range blocked {
			if b.Addr().Is4() != p.Addr().Is4() {
				continue
			}
			if b.Bits() <= p.Bits() && b.Contains(p.Addr()) {
				inside = true // p lies within a blocked network
				break
			}
			if p.Bits() < b.Bits() && p.Contains(b.Addr()) {
				partly = true // a blocked network lies within p
			}
		}
		switch {
		case inside:
		case !partly:
			out = append(out, p)
		default: // split p into its two halves
			bits := p.Bits() + 1
			hi := p.Addr().AsSlice()
			hi[p.Bits()/8] |= 0x80 >> (p.Bits() % 8)
			ha, _ := netip.AddrFromSlice(hi)
			todo = append(todo, netip.PrefixFrom(p.Addr(), bits), netip.PrefixFrom(ha, bits))
		}
	}
	return out
}
