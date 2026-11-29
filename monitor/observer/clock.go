package main

import (
	"encoding/binary"
	"net"
	"time"

	"golang.org/x/sys/unix"
)

// Clock produces UTC timestamps that are monotonic within a run:
// one (wall, monotonic) anchor is taken at start and every timestamp is the anchor
// plus elapsed monotonic time. Clock steps after start therefore cannot reorder events.
type Clock struct {
	wall0 time.Time // carries a monotonic reading
	ns0   int64     // wall0 as Unix nanoseconds
}

func NewClock() *Clock {
	now := time.Now()
	return &Clock{wall0: now, ns0: now.UnixNano()}
}

// Now returns UTC nanoseconds since the Unix epoch, monotonic within the run.
func (c *Clock) Now() int64 { return c.ns0 + int64(time.Since(c.wall0)) }

// Drift returns derived time minus the current wall clock (positive: derived is ahead).
func (c *Clock) Drift() int64 { return c.Now() - time.Now().UnixNano() }

// KernelClock is the kernel time status as maintained by systemd-timesyncd (adjtimex, read only).
type KernelClock struct {
	OffsetNs   int64
	EstErrorUs int64
	MaxErrorUs int64
	Unsynced   bool
}

func ReadKernelClock() (KernelClock, error) {
	var tx unix.Timex // Modes = 0: read only, no privileges needed
	if _, err := unix.Adjtimex(&tx); err != nil {
		return KernelClock{}, err
	}
	off := tx.Offset // microseconds unless STA_NANO is set
	if tx.Status&unix.STA_NANO == 0 {
		off *= 1000
	}
	return KernelClock{
		OffsetNs:   off,
		EstErrorUs: tx.Esterror,
		MaxErrorUs: tx.Maxerror,
		Unsynced:   tx.Status&unix.STA_UNSYNC != 0,
	}, nil
}

// SNTPOffset measures the local clock offset against an NTP server with one SNTP exchange
// (RFC 4330): offset = ((t1 - t0) + (t2 - t3)) / 2, positive when the local clock is behind.
func SNTPOffset(server string, timeout time.Duration) (offset, rtt time.Duration, err error) {
	conn, err := net.DialTimeout("udp", net.JoinHostPort(server, "123"), timeout)
	if err != nil {
		return 0, 0, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	req := make([]byte, 48)
	req[0] = 0x23 // LI=0, VN=4, Mode=3 (client)
	t0 := time.Now()
	putNTPTime(req[40:48], t0) // transmit timestamp, echoed as originate
	if _, err = conn.Write(req); err != nil {
		return 0, 0, err
	}
	resp := make([]byte, 48)
	if _, err = conn.Read(resp); err != nil {
		return 0, 0, err
	}
	t3 := time.Now()
	t1 := ntpTime(resp[32:40]) // server receive
	t2 := ntpTime(resp[40:48]) // server transmit
	offset = (t1.Sub(t0) + t2.Sub(t3)) / 2
	rtt = t3.Sub(t0) - t2.Sub(t1)
	return offset, rtt, nil
}

const ntpEpochOffset = 2208988800 // seconds from 1900-01-01 to 1970-01-01

func putNTPTime(b []byte, t time.Time) {
	sec := uint64(t.Unix()) + ntpEpochOffset
	frac := (uint64(t.Nanosecond()) << 32) / 1e9
	binary.BigEndian.PutUint32(b[0:4], uint32(sec))
	binary.BigEndian.PutUint32(b[4:8], uint32(frac))
}

func ntpTime(b []byte) time.Time {
	sec := int64(binary.BigEndian.Uint32(b[0:4])) - ntpEpochOffset
	frac := int64(binary.BigEndian.Uint32(b[4:8]))
	return time.Unix(sec, (frac*1e9)>>32)
}
