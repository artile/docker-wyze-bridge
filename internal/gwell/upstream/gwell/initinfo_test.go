package gwell

import (
	"encoding/binary"
	"testing"
)

func initInfoPayload(first, second uint16, names []string) []byte {
	p := make([]byte, 8, 8+44*len(names))
	binary.LittleEndian.PutUint32(p[0:4], 5)
	binary.LittleEndian.PutUint16(p[4:6], first)
	binary.LittleEndian.PutUint16(p[6:8], second)
	for i, name := range names {
		e := make([]byte, 44)
		binary.LittleEndian.PutUint32(e[0:4], uint32(0x1000+i))
		binary.LittleEndian.PutUint32(e[4:8], 0x00ABCDEF)
		copy(e[12:], name)
		p = append(p, e...)
	}
	return append(p, 0)
}

var accountWithWindowCam = []string{
	"GW_WC_80482CBE7FD7",
	"GW_GC1_80482CB08132", "GW_GC1_80482CB0865A", "GW_GC1_F0C88B120186",
	"GW_GC1_F0C88B120334", "GW_GC1_F0C88B120454", "GW_GC1_F0C88B1211A4",
	"GW_GC1_F0C88B1211BB", "GW_GC1_80482CB08650", "GW_GC1_F0C88B120180",
	"GW_GC1_F0C88B1204C0", "GW_GC1_F0C88B120554",
}

func TestInitInfoRespWithTwoDeviceGroupsAndAWindowCam(t *testing.T) {
	devs := ParseInitInfoResp(initInfoPayload(8, 4, accountWithWindowCam))
	if len(devs) != 12 {
		t.Fatalf("got %d devices, want 12: %+v", len(devs), devs)
	}
	for i, want := range accountWithWindowCam {
		if devs[i].Name != want {
			t.Fatalf("device %d = %q, want %q", i, devs[i].Name, want)
		}
		if devs[i].TID != uint64(0x00ABCDEF)<<32|uint64(0x1000+i) {
			t.Fatalf("device %d TID = %#x", i, devs[i].TID)
		}
	}
}

func TestInitInfoRespWithOneDeviceGroup(t *testing.T) {
	devs := ParseInitInfoResp(initInfoPayload(5, 0, accountWithWindowCam[1:6]))
	if len(devs) != 5 || devs[0].Name != "GW_GC1_80482CB08132" || devs[4].Name != "GW_GC1_F0C88B120454" {
		t.Fatalf("devices = %+v", devs)
	}
}

func TestInitInfoRespRejectsAnImplausibleCount(t *testing.T) {
	if devs := ParseInitInfoResp(initInfoPayload(0, 0, nil)); devs != nil {
		t.Fatalf("zero count: %+v", devs)
	}
	if devs := ParseInitInfoResp(initInfoPayload(30, 3, accountWithWindowCam)); devs != nil {
		t.Fatalf("33 devices: %+v", devs)
	}
}
