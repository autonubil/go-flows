package flows

import (
	"fmt"
	"testing"
)

type testEvent struct {
	key  string
	when DateTimeNanoseconds
}

func (e testEvent) Timestamp() DateTimeNanoseconds { return e.when }
func (e testEvent) Key() string                    { return e.key }
func (e testEvent) LowToHigh() bool                { return true }
func (e testEvent) SetWindow(uint64)               {}
func (e testEvent) Window() uint64                 { return 0 }
func (e testEvent) EventNr() uint64                { return 0 }

// testFlow stays active until its idle timer fires. BaseFlow.Event would stop it at once, because
// a table with no records has nothing that keeps a flow alive.
type testFlow struct {
	BaseFlow
}

func (f *testFlow) Event(_ Event, context *EventContext) {
	context.initFlow(f)
	f.AddTimer(TimerIdle, f.idleEvent, context.when+f.table.IdleTimeout)
}

func newTestTable(maxFlows int) *FlowTable {
	newflow := func(_ Event, table *FlowTable, key string, forward bool, context *EventContext, id uint64) Flow {
		f := &testFlow{}
		f.Init(table, key, forward, context, id)
		return f
	}
	return NewFlowTable(RecordListMaker{}, newflow, FlowOptions{IdleTimeout: 10 * SecondsInNanoseconds, MaxFlows: maxFlows}, false, 0)
}

func feed(tab *FlowTable, n int, prefix string, when DateTimeNanoseconds) {
	for i := 0; i < n; i++ {
		tab.Event(testEvent{key: fmt.Sprintf("%s%d", prefix, i), when: when})
	}
}

// At the cap a new flow is not refused: the flow nearest its timeout is exported early to make room.
func TestMaxFlowsExportsOldestWhenFull(t *testing.T) {
	tab := newTestTable(3)
	feed(tab, 3, "a", SecondsInNanoseconds)
	tab.Event(testEvent{key: "a1", when: 2 * SecondsInNanoseconds}) // a1 and a2 are busier than a0
	tab.Event(testEvent{key: "a2", when: 2 * SecondsInNanoseconds})
	tab.Event(testEvent{key: "b0", when: 3 * SecondsInNanoseconds})

	if got := len(tab.flows); got != 3 {
		t.Fatalf("flows in table = %d, want 3", got)
	}
	if got := tab.DroppedFlows(); got != 0 {
		t.Fatalf("dropped = %d, want 0", got)
	}
	if got := tab.EvictedFlows(); got != 1 {
		t.Fatalf("evicted = %d, want 1", got)
	}
	if _, ok := tab.flows["a0"]; ok {
		t.Errorf("a0, idle longest, still tracked")
	}
	for _, k := range []string{"a1", "a2", "b0"} {
		if _, ok := tab.flows[k]; !ok {
			t.Errorf("flow %s not tracked", k)
		}
	}
}

// A larger table frees a tenth of its cap at once, so the sort that picks the flows stays rare.
func TestMaxFlowsEvictsATenthAtOnce(t *testing.T) {
	tab := newTestTable(100)
	feed(tab, 100, "a", SecondsInNanoseconds)
	tab.Event(testEvent{key: "b0", when: 2 * SecondsInNanoseconds})

	if got := tab.EvictedFlows(); got != 10 {
		t.Fatalf("evicted = %d, want 10", got)
	}
	if got := len(tab.flows); got != 91 {
		t.Fatalf("flows in table = %d, want 91", got)
	}
}

func TestMaxFlowsReclaimsIdleFlowsBeforeRefusing(t *testing.T) {
	tab := newTestTable(3)
	feed(tab, 3, "a", SecondsInNanoseconds)

	// Past the idle timeout but before any periodic Expire: the full table must free the idle
	// flows itself instead of refusing the new ones.
	later := 20 * SecondsInNanoseconds
	feed(tab, 3, "b", later)

	if got := tab.DroppedFlows(); got != 0 {
		t.Fatalf("dropped = %d, want 0 (idle flows should have been reclaimed)", got)
	}
	for i := 0; i < 3; i++ {
		if _, ok := tab.flows[fmt.Sprintf("b%d", i)]; !ok {
			t.Fatalf("flow b%d not tracked", i)
		}
	}
}

func TestMaxFlowsZeroIsUnlimited(t *testing.T) {
	tab := newTestTable(0)
	feed(tab, 1000, "a", SecondsInNanoseconds)

	if got := len(tab.flows); got != 1000 {
		t.Fatalf("flows in table = %d, want 1000", got)
	}
	if got := tab.DroppedFlows(); got != 0 {
		t.Fatalf("dropped = %d, want 0", got)
	}
}
