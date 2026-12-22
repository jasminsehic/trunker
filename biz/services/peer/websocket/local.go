package websocket

import (
	"context"
	"errors"
	"math"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/PBH-BTN/trunker/biz/config"
	"github.com/PBH-BTN/trunker/biz/model"
	"github.com/PBH-BTN/trunker/biz/services/peer/common"
	"github.com/PBH-BTN/trunker/biz/services/producer"
	"github.com/PBH-BTN/trunker/service/cache"
	"github.com/PBH-BTN/trunker/utils"
	"github.com/PBH-BTN/trunker/utils/collections/mapx"
	"github.com/bytedance/gg/gcond"
	"github.com/bytedance/gopkg/util/gopool"
	json "github.com/bytedance/sonic"
	"github.com/xxjwxc/gowp/workpool"
)

type manager struct {
	infoHashMap mapx.SyncStringMap[*infoHashRoot]
}

func newManager() *manager {
	return &manager{
		infoHashMap: mapx.NewSkipMap[*infoHashRoot](),
	}
}

type infoHashRoot struct {
	infoHash      string
	peerMap       mapx.SyncStringMap[*common.Peer]
	announceQueue mapx.SyncStringMap[*peerAnnounceQueue]
}

type peerAnnounceSlot struct {
	done chan struct{}
}

type peerAnnounceQueue struct {
	tail atomic.Pointer[peerAnnounceSlot]
}

// lock serializes a peer's announce updates in the order they acquire a slot.
func (queue *peerAnnounceQueue) lock() func() {
	slot := &peerAnnounceSlot{done: make(chan struct{})}
	previous := queue.tail.Swap(slot)
	if previous != nil {
		<-previous.done
	}
	return func() {
		close(slot.done)
		queue.tail.CompareAndSwap(slot, nil)
	}
}

// lockPeerAnnounce uses the concurrent skip map to find a per-peer queue
// without a shared mutex. Queue entries remain for the lifetime of the root so that
// concurrent stopped/restarted announces cannot accidentally use separate queues.
func (root *infoHashRoot) lockPeerAnnounce(peerID string) func() {
	queue, _ := root.announceQueue.LoadOrStoreLazy(peerID, func() *peerAnnounceQueue {
		return &peerAnnounceQueue{}
	})
	return queue.lock()
}

func updateKnownPeer(knownPeer, announced *common.Peer) {
	announced.PreserveSeederStatus(knownPeer)
	knownPeer.Uploaded = announced.Uploaded
	knownPeer.Downloaded = announced.Downloaded
	knownPeer.LastSeen = announced.LastSeen
	knownPeer.Event = announced.Event
	knownPeer.Left = announced.Left
	knownPeer.SetSeederStatusFrom(announced)
}

func (m *manager) removeStoppedPeer(infoHash, peerID string) {
	root, ok := m.infoHashMap.Load(infoHash)
	if !ok {
		return
	}
	unlock := root.lockPeerAnnounce(peerID)
	defer unlock()
	root.peerMap.Delete(peerID)
}

func (m *manager) HandleAnnouncePeer(ctx context.Context, req *model.AnnounceRequest) ([]*common.Peer, error) {
	peer := &common.Peer{
		ID:         req.PeerID,
		IP:         net.ParseIP(req.IP),
		IPv4:       net.ParseIP(req.IPv4),
		IPv6:       net.ParseIP(req.IPv6),
		ClientIP:   req.ClientIP,
		Uploaded:   gcond.If(req.Uploaded >= 0, uint64(req.Uploaded), 0),
		Left:       gcond.If(req.Left >= 0, uint64(req.Left), math.MaxUint64),
		Port:       req.Port,
		Type:       req.Type,
		Downloaded: gcond.If(req.Downloaded >= 0, uint64(req.Downloaded), 0),
		Offers:     req.Offers,
		LastSeen:   time.Now(),
		Event:      common.ParsePeerEvent(req.Event),
		UserAgent:  req.UserAgent,
		Conn:       req.Conn,
		Source:     req.Source,
	}
	if peer.IPv4 != nil && peer.IPv4.To4() == nil {
		return nil, errors.New("invalid address")
	}
	if peer.IPv6 != nil && peer.IPv6.To4() != nil {
		return nil, errors.New("invalid address")
	}

	// A stopped announce must not create an otherwise empty swarm entry.
	// If the swarm already exists, serialize its removal with that peer's updates.
	if peer.Event == common.PeerEvent_Stopped {
		m.removeStoppedPeer(req.InfoHash, peer.GetKey())
		_ = peer.Conn.Close()
		return nil, nil
	}

	root, exists := m.infoHashMap.LoadOrStoreLazy(req.InfoHash, func() *infoHashRoot {
		return &infoHashRoot{
			infoHash: req.InfoHash,
			peerMap:       mapx.NewSkipMap[*common.Peer](),
			announceQueue: mapx.NewSkipMap[*peerAnnounceQueue](),
		}
	})
	unlock := root.lockPeerAnnounce(peer.GetKey())
	defer unlock()

	peer.Conn.CloseCallback = func() {
		if v, ok := root.peerMap.LoadAndDelete(req.PeerID); ok {
			v.Conn = nil
		}
	}
	if !exists { // first seen torrent
		root.peerMap.LoadOrStore(peer.GetKey(), peer)
		gopool.CtxGo(ctx, func() { producer.SendPeerEvent(ctx, req.InfoHash, peer) })
		return nil, nil
	}

	// Apply state changes synchronously within the peer's ordered announce slot.
	if knownPeer, ok := root.peerMap.Load(peer.GetKey()); ok {
		if (knownPeer.Left != 0 && peer.Left == 0) || knownPeer.Event != peer.Event {
			gopool.CtxGo(ctx, func() { producer.SendPeerEvent(ctx, req.InfoHash, peer) })
		}
		updateKnownPeer(knownPeer, peer)
	} else {
		root.peerMap.LoadOrStore(peer.GetKey(), peer)
	}
	// get return
	resp := make([]*common.Peer, 0, utils.Positive(min(root.peerMap.Len(), req.NumWant)))
	root.peerMap.Range(func(_ string, value *common.Peer) bool {
		if value.Type != peer.Type { // same type peer only
			return true
		}
		if value.Type == model.PeerTypeWebtorrent {
			if value.Conn == nil {
				return true
			}
		}
		if value.Event == common.PeerEvent_Stopped { // stopped peer should not return
			return true
		}
		if value.ID == peer.ID {
			return true
		}
		if peer.Type == model.PeerTypeWebtorrent && !common.CanReceiveOffersFrom(peer, value) {
			return true
		}

		if len(resp) >= req.NumWant {
			return false
		}
		resp = append(resp, value)
		return true
	})

	return resp, nil
}

func (m *manager) Scrape(ctx context.Context, infoHash string) (*model.ScrapeFile, error) {
	if config.AppConfig.Cache.Enable {
		if v, ok := cache.Get[model.ScrapeFile](ctx, "scrape_ws_"+infoHash); ok {
			return v, nil
		}
	}
	root, ok := m.infoHashMap.Load(infoHash)
	if !ok {
		return &model.ScrapeFile{
			Complete:   0,
			Incomplete: 0,
			Downloaded: 0,
			Seeder:     0,
		}, nil
	}
	var complete, incomplete, downloaded, seeder atomic.Int64
	p := workpool.New(runtime.NumCPU() * 2)
	root.peerMap.Range(func(_ string, value *common.Peer) bool {
		p.Do(func() error {
			if value.IsSeeder() {
				complete.Add(1)
				if value.Left == 0 {
					// Zero bytes remaining means the peer has completed the torrent.
					downloaded.Add(1)
				}
				seeder.Add(1)
			} else {
				incomplete.Add(1)
			}
			return nil
		})
		return true
	})

	_ = p.Wait()
	ret := &model.ScrapeFile{
		Seeder:     int(seeder.Load()),
		Complete:   int(complete.Load()),
		Incomplete: int(incomplete.Load()),
		Downloaded: int(downloaded.Load()), // 这个目前不实现
	}
	if config.AppConfig.Cache.Enable {
		_ = cache.Set(ctx, "scrape_ws_"+infoHash, ret, time.Minute*5)
	}
	return ret, nil
}

func (m *manager) AnswerToPeer(ctx context.Context, infoHash string, peerID string, answerBody []byte) error {
	root, ok := m.infoHashMap.Load(infoHash)
	if !ok {
		return errors.New("info hash not found")
	}
	peer, ok := root.peerMap.Load(peerID)
	if !ok {
		return errors.New("peer not found")
	}
	if peer.Conn == nil {
		return errors.New("peer not connected")
	}
	resp := map[string]any{}
	_ = json.Unmarshal(answerBody, &resp)
	delete(resp, "to_peer_id")
	err := peer.Conn.WriteJSON(resp)
	if err != nil {
		if strings.Contains(err.Error(), "close") {
			peer.Conn = nil
			return errors.New("remote peer offline")
		}
		return err
	}
	return nil
}
