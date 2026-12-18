// SPDX-FileCopyrightText: 2026 intERLab-AIT
//
// SPDX-License-Identifier: GPL-3.0-or-later

package application_agent

import (
	"testing"

	log "github.com/sirupsen/logrus"

	"github.com/dtn7/dtn7-go/internal/testhelpers"
	"github.com/dtn7/dtn7-go/pkg/bpv7"
	"github.com/dtn7/dtn7-go/pkg/store"
)

// stubAgent either accepts every bundle or refuses each one with a NoSuchIDError.
type stubAgent struct {
	name      string
	accept    bool
	delivered int
}

func (a *stubAgent) Name() string                           { return a.name }
func (a *stubAgent) String() string                         { return a.name }
func (a *stubAgent) Endpoints() []bpv7.EndpointID           { return nil }
func (a *stubAgent) DeliverAdminRecord(_ *bpv7.Bundle) bool { return true }
func (a *stubAgent) Start() error                           { return nil }
func (a *stubAgent) Shutdown()                              {}
func (a *stubAgent) GC()                                    {}

func (a *stubAgent) DeliverBundle(bd *store.BundleDescriptor) error {
	if !a.accept {
		return NewNoSuchIDError(bd.ID().SourceNode)
	}
	a.delivered++
	return nil
}

// A bundle must reach every agent, even if another agent, asked first, does not know its destination.
// Agents are kept in a map, so the order in which they are asked is random.
func TestManager_DeliverBundleReachesAllAgents(t *testing.T) {
	log.SetLevel(log.ErrorLevel)
	nodeID, _ := bpv7.NewEndpointID("dtn://test/")
	if err := store.InitialiseStore(nodeID, t.TempDir(), store.Config{}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.ShutdownStore(); err != nil {
			t.Fatal(err)
		}
	}()

	bndl := testhelpers.RandomBundle.Example()
	bdesc, err := store.GetStoreSingleton().InsertBundle(bndl)
	if err != nil {
		t.Fatal(err)
	}

	refusing := &stubAgent{name: "refusing"}
	accepting := &stubAgent{name: "accepting", accept: true}
	manager := Manager{agents: map[string]ApplicationAgent{
		refusing.name:  refusing,
		accepting.name: accepting,
	}}

	const rounds = 400
	for i := 0; i < rounds; i++ {
		manager.DeliverBundle(bdesc)
	}

	if accepting.delivered != rounds {
		t.Fatalf("accepting agent received %d of %d bundles", accepting.delivered, rounds)
	}
}
