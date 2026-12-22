package websocket

import (
	"testing"
	"time"

	"github.com/PBH-BTN/trunker/biz/services/peer/common"
	"github.com/PBH-BTN/trunker/utils/collections/mapx"
)

func TestAnnounceQueuePreservesCompletedSeeder(t *testing.T) {
	root := &infoHashRoot{announceQueue: mapx.NewSkipMap[*peerAnnounceQueue]()}
	stored := &common.Peer{Left: 100, Event: common.PeerEvent_Started}

	// Keep the first announce in-flight while the completion announce queues.
	unlockFirst := root.lockPeerAnnounce("peer")
	secondReady := make(chan struct{})
	secondDone := make(chan struct{})
	go func() {
		unlockSecond := root.lockPeerAnnounce("peer")
		close(secondReady)
		updateKnownPeer(stored, &common.Peer{Left: 0, Event: common.PeerEvent_Completed})
		unlockSecond()
		close(secondDone)
	}()

	select {
	case <-secondReady:
		t.Fatal("completion announce passed the earlier announce")
	case <-time.After(20 * time.Millisecond):
	}
	unlockFirst()

	select {
	case <-secondReady:
	case <-time.After(time.Second):
		t.Fatal("queued completion announce did not proceed")
	}

	// This paused announce is queued after completion and must read the
	// completion state from the stored peer when it applies its update.
	unlockPaused := root.lockPeerAnnounce("peer")
	updateKnownPeer(stored, &common.Peer{Left: 0, Event: common.PeerEvent_Paused})
	unlockPaused()

	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("completion announce did not finish")
	}
	if !stored.IsSeeder() {
		t.Fatal("completed seeder became incomplete after completed then paused announces")
	}
}

func TestStoppedFirstAnnounceDoesNotCreateSwarm(t *testing.T) {
	m := newManager()
	m.removeStoppedPeer("infohash", "peer")

	if _, ok := m.infoHashMap.Load("infohash"); ok {
		t.Fatal("stopped first announce created an empty swarm")
	}
}

func TestStoppedAnnounceRemovesExistingPeer(t *testing.T) {
	m := newManager()
	root, _ := m.infoHashMap.LoadOrStoreLazy("infohash", func() *infoHashRoot {
		return &infoHashRoot{
			peerMap:       mapx.NewSkipMap[*common.Peer](),
			announceQueue: mapx.NewSkipMap[*peerAnnounceQueue](),
		}
	})
	root.peerMap.LoadOrStore("peer", &common.Peer{ID: "peer", Event: common.PeerEvent_Started})

	m.removeStoppedPeer("infohash", "peer")
	if root.peerMap.Len() != 0 {
		t.Fatal("stopped announce did not remove the existing peer")
	}
}
