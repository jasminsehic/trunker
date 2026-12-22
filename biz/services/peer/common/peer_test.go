package common

import "testing"

func TestSeederOfferEligibility(t *testing.T) {
	seed := &Peer{Left: 0, Event: PeerEvent_Started}
	leecher := &Peer{Left: 100, Event: PeerEvent_Started}
	completed := &Peer{Left: 100, Event: PeerEvent_Completed}
	partial := &Peer{Left: 0, Event: PeerEvent_Paused}

	if !seed.IsSeeder() {
		t.Fatal("left=0 peer should be a seeder")
	}
	if !completed.IsSeeder() {
		t.Fatal("completed event should identify a seeder")
	}
	if partial.IsSeeder() {
		t.Fatal("BEP 21 paused partial seed must remain a leecher")
	}
	if !CanReceiveOffersFrom(seed, leecher) {
		t.Fatal("seeder offers should reach leechers")
	}
	if !CanReceiveOffersFrom(seed, partial) {
		t.Fatal("seeder offers should reach partial seeds")
	}
	if CanReceiveOffersFrom(seed, completed) {
		t.Fatal("seeder offers must not reach other seeders")
	}
	if !CanReceiveOffersFrom(leecher, seed) {
		t.Fatal("leecher offers should still reach seeders")
	}
	if ParsePeerEvent("paused") != PeerEvent_Paused {
		t.Fatal("paused event was not parsed")
	}
}

func TestPausedAnnouncePreservesExistingSeeder(t *testing.T) {
	seeder := &Peer{Left: 0, Event: PeerEvent_Paused}
	seeder.PreserveSeederStatus(&Peer{Left: 100, Event: PeerEvent_Completed})
	partialSeed := &Peer{Left: 0, Event: PeerEvent_Paused}
	partialSeed.PreserveSeederStatus(&Peer{Left: 100, Event: PeerEvent_Started})

	if !seeder.IsSeeder() {
		t.Fatal("paused announce changed an existing seeder to incomplete")
	}
	stored := &Peer{Event: PeerEvent_Paused}
	stored.SetSeederStatusFrom(seeder)
	if !stored.IsSeeder() {
		t.Fatal("stored paused seeder status was not preserved")
	}
	if partialSeed.IsSeeder() {
		t.Fatal("new paused partial seed must remain incomplete")
	}
	if CanReceiveOffersFrom(seeder, seeder) {
		t.Fatal("seeder offers must not be sent to another seeder")
	}
	if !CanReceiveOffersFrom(seeder, partialSeed) {
		t.Fatal("seeder offers should reach paused partial seeds")
	}
}
