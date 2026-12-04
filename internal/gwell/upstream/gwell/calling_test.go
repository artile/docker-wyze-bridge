package gwell

import (
	"encoding/binary"
	"net"
	"testing"
	"time"
)

func frame(sub byte, n int) []byte {
	f := make([]byte, n)
	f[0] = 0x7E
	f[1] = sub
	return f
}

func callingAck(ip net.IP, port uint16) []byte {
	f := frame(SubTypeCalling, 38)
	copy(f[32:36], ip.To4())
	binary.LittleEndian.PutUint16(f[36:38], port)
	return f
}

func mtpRes(outer net.IP, outerPort uint16, relays []RelayAddr) []byte {
	f := frame(0xA3, 0x7A+16*len(relays))
	binary.LittleEndian.PutUint16(f[0x58:0x5A], outerPort)
	copy(f[0x60:0x64], outer.To4())
	f[0x78] = byte(len(relays))
	off := 0x7A
	for _, r := range relays {
		binary.LittleEndian.PutUint64(f[off:off+8], r.SessionID)
		var flags uint16
		if r.TCP {
			flags = 1 << 2
		}
		binary.LittleEndian.PutUint16(f[off+8:off+10], flags)
		binary.LittleEndian.PutUint16(f[off+10:off+12], r.Port)
		copy(f[off+12:off+16], r.IP.To4())
		off += 16
	}
	return f
}

// accountBurst is what the server sent around a CALLING ACK on the
// 12-device account (remo-dev, 2026-12-04, misha_sf__camera).
func accountBurst() [][]byte {
	var b [][]byte
	for _, n := range []int{752, 1009, 959, 1000, 1003, 1005, 1005} {
		b = append(b, frame(0xAA, n))
	}
	b = append(b, frame(0x0D, 72))
	b = append(b, callingAck(net.IPv4(213, 136, 80, 81), 41417))
	b = append(b, frame(0xB1, 56), frame(0xC3, 68))
	for _, n := range []int{1009, 752} {
		b = append(b, frame(0xAA, n))
	}
	b = append(b, frame(0xB1, 66), frame(0xAA, 1009), frame(0xA7, 561))
	for _, n := range []int{959, 1003, 1000, 1005} {
		b = append(b, frame(0xAA, n))
	}
	return b
}

var testRelays = []RelayAddr{
	{IP: net.IPv4(3, 13, 212, 24), Port: 28800, TCP: true, SessionID: 7},
	{IP: net.IPv4(18, 118, 90, 161), Port: 51701, SessionID: 8},
}

func TestCallingWaitsForMTPResBehindTheAccountBurst(t *testing.T) {
	c := newCallingCollector("[test]", "")
	now := time.Unix(1000, 0)
	burst := accountBurst()
	if len(burst) < 20 {
		t.Fatalf("burst has %d frames; the case needs MTP_RES after frame 20", len(burst))
	}
	for i, f := range burst {
		if c.handle(f, len(f), now) {
			t.Fatalf("frame %d (sub 0x%02X) ended the wait", i, f[1])
		}
		if _, ok := c.readDeadline(now, now.Add(callingCollectTimeout)); !ok {
			t.Fatalf("wait over after frame %d", i)
		}
	}
	res := mtpRes(net.IPv4(172, 59, 188, 146), 35857, testRelays)
	if !c.handle(res, len(res), now) {
		t.Fatal("MTP_RES did not end the wait")
	}
	if !c.relayIP.Equal(net.IPv4(213, 136, 80, 81)) || c.relayPort != 41417 {
		t.Fatalf("CALLING ACK peer = %s:%d", c.relayIP, c.relayPort)
	}
	if !c.peerOuterIP.Equal(net.IPv4(172, 59, 188, 146)) || c.peerOuterPort != 35857 {
		t.Fatalf("MTP_RES outer = %s:%d", c.peerOuterIP, c.peerOuterPort)
	}
	if len(c.relayAddrs) != 2 || !c.relayAddrs[0].TCP || c.relayAddrs[1].Port != 51701 {
		t.Fatalf("relay addresses = %+v", c.relayAddrs)
	}
}

func TestRelayOnlyAckStillTakesMTPResBehindOtherFrames(t *testing.T) {
	c := newCallingCollector("[test]", "")
	start := time.Unix(1000, 0)
	end := start.Add(callingCollectTimeout)
	ack := callingAck(net.IPv4zero, 0)
	c.handle(ack, len(ack), start)
	at := start.Add(100 * time.Millisecond)
	for _, n := range []int{752, 1009, 959} {
		f := frame(0xAA, n)
		if c.handle(f, n, at) {
			t.Fatal("0xAA ended the wait")
		}
	}
	if d, ok := c.readDeadline(at, end); !ok || !d.Equal(start.Add(relayOnlyGrace)) {
		t.Fatalf("relay-only deadline = %v %v", d, ok)
	}
	res := mtpRes(net.IPv4(172, 59, 188, 146), 35857, testRelays)
	if !c.handle(res, len(res), start.Add(300*time.Millisecond)) || len(c.relayAddrs) != 2 {
		t.Fatalf("late MTP_RES lost: relays %+v", c.relayAddrs)
	}
}

func TestRelayOnlyAckEndsTheWaitAfterTheGrace(t *testing.T) {
	c := newCallingCollector("[test]", "")
	start := time.Unix(1000, 0)
	ack := callingAck(net.IPv4zero, 0)
	c.handle(ack, len(ack), start)
	if _, ok := c.readDeadline(start.Add(relayOnlyGrace), start.Add(callingCollectTimeout)); ok {
		t.Fatal("relay-only wait not over after the grace")
	}
}

func TestCallingWaitEndsAtTheOverallTimeout(t *testing.T) {
	c := newCallingCollector("[test]", "10.0.0.5")
	start := time.Unix(1000, 0)
	end := start.Add(callingCollectTimeout)
	if d, ok := c.readDeadline(start, end); !ok || !d.Equal(start.Add(callingSilence)) {
		t.Fatalf("first deadline = %v %v", d, ok)
	}
	if d, ok := c.readDeadline(end.Add(-time.Second), end); !ok || !d.Equal(end) {
		t.Fatalf("deadline near the end = %v %v", d, ok)
	}
	if _, ok := c.readDeadline(end, end); ok {
		t.Fatal("wait not over at the timeout")
	}
}
