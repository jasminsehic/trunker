package handler

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/PBH-BTN/trunker/biz/model"
	"github.com/PBH-BTN/trunker/biz/services/peer/common"
)

func TestMarkMissingLeftAsUnknown(t *testing.T) {
	tests := []struct {
		name string
		msg  string
		want int64
	}{
		{name: "missing", msg: `{"action":"announce"}`, want: -1},
		{name: "null", msg: `{"action":"announce","left":null}`, want: -1},
		{name: "explicit zero", msg: `{"action":"announce","left":0}`, want: 0},
		{name: "positive", msg: `{"action":"announce","left":123}`, want: 123},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := model.AnnounceRequest{}
			if err := json.Unmarshal([]byte(tt.msg), &req); err != nil {
				t.Fatal(err)
			}
			markMissingLeftAsUnknown([]byte(tt.msg), &req)
			if req.Left != tt.want {
				t.Fatalf("left = %d, want %d", req.Left, tt.want)
			}
		})
	}
}

func TestUnknownLeftPeerCanReceiveSeederOffers(t *testing.T) {
	seeder := &common.Peer{Left: 0, Event: common.PeerEvent_Started}
	unknown := &common.Peer{Left: math.MaxUint64, Event: common.PeerEvent_Started}
	explicitSeeder := &common.Peer{Left: 0, Event: common.PeerEvent_Started}

	if !common.CanReceiveOffersFrom(seeder, unknown) {
		t.Fatal("peer with unknown left should remain eligible to receive seeder offers")
	}
	if common.CanReceiveOffersFrom(seeder, explicitSeeder) {
		t.Fatal("peer with explicit left=0 should be classified as a seeder")
	}
}
