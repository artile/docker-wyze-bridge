package gwell

import (
	"encoding/binary"
	"log"
	"net"
	"time"
)

const (
	// callingCollectTimeout bounds the wait for CALLING ACK and MTP_RES.
	callingCollectTimeout = 8 * time.Second
	// callingSilence ends the wait when the server sends nothing this long.
	callingSilence = 3 * time.Second
	// relayOnlyGrace is how long MTP_RES may still come after a CALLING
	// ACK with peer 0.0.0.0:0 for a camera without a LAN IP.
	relayOnlyGrace = 500 * time.Millisecond
)

// callingCollector reads the server's answers to CALLING: the CALLING ACK
// (peer address) and MTP_RES_RESPONSE (camera address and relay nodes).
// Other frames are skipped and do not end the wait.
type callingCollector struct {
	prefix string
	lanIP  string

	relayIP   net.IP
	relayPort uint16

	peerOuterIP     net.IP
	peerOuterPort   uint16
	peerSessionPort uint16
	peerLanPort     uint16
	relayAddrs      []RelayAddr
	gotMTPRes       bool

	relayOnlyUntil time.Time
}

func newCallingCollector(prefix, lanIP string) *callingCollector {
	return &callingCollector{prefix: prefix, lanIP: lanIP}
}

// readDeadline returns the deadline of the next read, or false when the
// wait is over.
func (c *callingCollector) readDeadline(now, end time.Time) (time.Time, bool) {
	d := now.Add(callingSilence)
	if d.After(end) {
		d = end
	}
	if !c.relayOnlyUntil.IsZero() && d.After(c.relayOnlyUntil) {
		d = c.relayOnlyUntil
	}
	return d, now.Before(d)
}

// handle takes one decrypted frame of n bytes. It returns true when
// MTP_RES has arrived and the wait is over.
func (c *callingCollector) handle(decrypted []byte, n int, now time.Time) bool {
	if n > len(decrypted) {
		n = len(decrypted)
	}
	if n < 2 {
		return false
	}
	switch sub := decrypted[1]; {
	case sub == SubTypeCalling && n >= 38:
		c.relayIP = net.IPv4(decrypted[32], decrypted[33], decrypted[34], decrypted[35])
		c.relayPort = binary.LittleEndian.Uint16(decrypted[36:38])
		log.Printf("%s CALLING ACK: peer=%s:%d", c.prefix, c.relayIP, c.relayPort)
		// For relay-only cameras (0.0.0.0:0, no LAN IP) MTP_RES often never
		// comes; wait only a short time for it, every second counts for TCP
		// relay matching.
		if c.relayIP.Equal(net.IPv4zero) && c.lanIP == "" && c.relayOnlyUntil.IsZero() {
			c.relayOnlyUntil = now.Add(relayOnlyGrace)
		}
	case sub == 0xA3 && n >= 0x68:
		c.peerOuterPort = binary.LittleEndian.Uint16(decrypted[0x58:0x5A])
		c.peerOuterIP = net.IPv4(decrypted[0x60], decrypted[0x61], decrypted[0x62], decrypted[0x63])
		c.peerSessionPort = binary.LittleEndian.Uint16(decrypted[0x5E:0x60])
		c.peerLanPort = binary.LittleEndian.Uint16(decrypted[0x5A:0x5C])
		log.Printf("%s MTP_RES: outer=%s:%d session=%d lan=%d",
			c.prefix, c.peerOuterIP, c.peerOuterPort, c.peerSessionPort, c.peerLanPort)
		if n >= 0x7B {
			relayV4Count := int(decrypted[0x78])
			if relayV4Count > 32 {
				relayV4Count = 32
			}
			relayOff := 0x7A
			for ri := 0; ri < relayV4Count && relayOff+16 <= n; ri++ {
				rFlags := binary.LittleEndian.Uint16(decrypted[relayOff+8 : relayOff+10])
				rPort := binary.LittleEndian.Uint16(decrypted[relayOff+10 : relayOff+12])
				rIP := net.IPv4(decrypted[relayOff+12], decrypted[relayOff+13], decrypted[relayOff+14], decrypted[relayOff+15])
				isTCP := (rFlags>>2)&1 == 1
				relaySessID := binary.LittleEndian.Uint64(decrypted[relayOff : relayOff+8])
				c.relayAddrs = append(c.relayAddrs, RelayAddr{IP: rIP, Port: rPort, TCP: isTCP, SessionID: relaySessID})
				relayOff += 16
			}
			log.Printf("%s got %d relay addresses", c.prefix, len(c.relayAddrs))
		}
		c.gotMTPRes = true
		// Relay servers expire quickly: stop waiting at once.
		return true
	}
	return false
}

// finish logs a relay-only CALLING without MTP_RES.
func (c *callingCollector) finish() {
	if !c.gotMTPRes && !c.relayOnlyUntil.IsZero() {
		log.Printf("%s relay-only: no MTP_RES after CALLING ACK", c.prefix)
	}
}
