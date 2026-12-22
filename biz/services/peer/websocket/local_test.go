package websocket

import (
	"testing"

	"github.com/PBH-BTN/trunker/biz/model"
	"github.com/PBH-BTN/trunker/biz/services/peer/common"
)

func TestUpdateKnownPeerPreservesCompletedStatusAcrossPausedAnnounce(t *testing.T) {
	stored := &common.Peer{Left: 100, Event: common.PeerEvent_Started}
	completed := &common.Peer{Left: 0, Event: common.PeerEvent_Completed}
	updateKnownPeer(stored, completed)

	paused := &common.Peer{Left: 0, Event: common.PeerEvent_Paused}
	updateKnownPeer(stored, paused)

	if !stored.IsSeeder() {
		t.Fatal("paused announce lost the completion state established by completed announce")
	}
}

func TestFirstStoppedAnnounceDoesNotInsertPeer(t *testing.T) {
	m := newManager()
	req := &model.AnnounceRequest{
		HttpAnnounceRequest: model.HttpAnnounceRequest{
			InfoHash: "test-info-hash",
			PeerID:   "test-peer",
			Event:    "stopped",
			Type:     model.PeerTypeWebtorrent,
		},
	}

	peers, err := m.HandleAnnouncePeer(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if len(peers) != 0 {
		t.Fatalf("returned %d peers for first stopped announce, want 0", len(peers))
	}

	root, ok := m.infoHashMap.Load(req.InfoHash)
	if !ok {
		t.Fatal("expected torrent root to exist")
	}
	if got := root.peerMap.Len(); got != 0 {
		t.Fatalf("stored %d peers after first stopped announce, want 0", got)
	}
}
