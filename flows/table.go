package flows

import (
	"log"
	"sort"
	"sync/atomic"
)

// FlowCreator is responsible for creating new flows. Supplied values are event, the flowtable, a flow key, and the current time.
type FlowCreator func(Event, *FlowTable, string, bool, *EventContext, uint64) Flow

// TableStats holds statistics for this table
type TableStats struct {
	// Packets is the number of packets processed
	Packets uint64
	// Flows is the number of flows processed
	Flows uint64
	// Maxflows is the maximum number of concurrent flows processed
	Maxflows uint64
	// Dropped is the number of packets that would have opened a new flow while the table was at
	// MaxFlows. Updated atomically, so DroppedFlows can be read while the table is running.
	Dropped uint64
	// Evicted is the number of flows exported early to make room at MaxFlows. Updated atomically.
	Evicted uint64
}

// FlowTable holds flows assigned to flow keys and handles expiry, events, and flow creation.
type FlowTable struct {
	FlowOptions
	flows     map[string]int
	flowlist  []Flow
	freelist  []int
	newflow   FlowCreator
	records   RecordListMaker
	Stats     TableStats
	context   *EventContext
	flowID    uint64
	window    uint64
	exports   []*exportRecord
	id        uint8
	fivetuple bool
	eof       bool
	expiring  bool
	// lastFull is when the table last swept itself because it was at MaxFlows
	lastFull DateTimeNanoseconds
}

// NewFlowTable returns a new flow table utilizing features, the newflow function called for unknown flows, and the active and idle timeout.
func NewFlowTable(records RecordListMaker, newflow FlowCreator, options FlowOptions, fivetuple bool, id uint8) *FlowTable {
	var exports []*exportRecord
	if options.SortOutput != SortTypeNone {
		exports = make([]*exportRecord, len(records.list))
		for i := range exports {
			exports[i] = makeExportHead()
		}
	}
	ret := &FlowTable{
		flows:       make(map[string]int),
		newflow:     newflow,
		FlowOptions: options,
		records:     records,
		fivetuple:   fivetuple,
		context:     &EventContext{},
		exports:     exports,
		id:          id,
	}
	return ret
}

func (tab *FlowTable) pushExport(r int, e *exportRecord) {
	if tab.SortOutput == SortTypeNone {
		return
	}
	if tab.expiring && tab.SortOutput == SortTypeExpiryTime {
		return
	}
	e.unlink()
	e.insert(tab.exports[r])
}

// Expire expires all unhandled timer events. Can be called periodically to conserve memory.
func (tab *FlowTable) Expire(when DateTimeNanoseconds) {
	if when < tab.context.when {
		log.Printf("Warning: Time jumped backwards on expiry (%d -> %d = %d)\n", tab.context.when, when, tab.context.when-when)
	}
	tab.context.when = when
	tab.expiring = true
	for _, elem := range tab.flowlist {
		if elem == nil {
			continue
		}
		if when > elem.nextEvent() {
			elem.expire(tab.context)
		}
	}
	tab.expiring = false
	if tab.SortOutput == SortTypeExpiryTime {
		tab.flushAllExports()
	} else if tab.SortOutput != SortTypeNone {
		tab.flushExports()
	}
}

// Event needs to be called for every event (e.g., a received packet). Handles flow expiry if the event belongs to a flow, flow creation, and forwarding the event to the flow.
func (tab *FlowTable) Event(event Event) {
	tab.Stats.Packets++
	when := event.Timestamp()
	key := event.Key()
	lowToHigh := event.LowToHigh()

	tab.context.when = when

	if tab.WindowExpiry {
		window := event.Window()
		if window != tab.window {
			tab.expireWindow()
			tab.window = window
		}
	}

	elem, ok := tab.flows[key]
	if ok {
		elem := tab.flowlist[elem]
		if elem != nil {
			if when > elem.nextEvent() {
				elem.expire(tab.context)
				ok = elem.Active()
			}
			if ok {
				tab.context.forward = lowToHigh == elem.firstLowToHigh()
				elem.Event(event, tab.context)
			}
		} else {
			ok = false
		}
	}
	if !ok {
		if tab.full(when) {
			atomic.AddUint64(&tab.Stats.Dropped, 1)
			return
		}
		elem := tab.newflow(event, tab, key, lowToHigh, tab.context, tab.flowID)
		tab.flowID++
		tab.Stats.Flows++
		var new int
		freelen := len(tab.freelist)
		if freelen == 0 {
			new = len(tab.flowlist)
			tab.flowlist = append(tab.flowlist, elem)
		} else {
			new, tab.freelist = tab.freelist[freelen-1], tab.freelist[:freelen-1]
			tab.flowlist[new] = elem
		}
		tab.flows[key] = new
		nflows := uint64(len(tab.flows))
		if nflows > tab.Stats.Maxflows {
			tab.Stats.Maxflows = nflows
		}
		tab.context.forward = true
		elem.Event(event, tab.context)
	}
	if tab.SortOutput == SortTypeStartTime || tab.SortOutput == SortTypeStopTime {
		tab.flushExports()
	}
}

// full reports whether the table is at MaxFlows. At the cap it first expires whatever has timed out,
// since the caller's periodic Expire can be far off and most of a full table is usually idle flows
// waiting for it. That sweep walks the whole table, so it runs at most once per second of packet
// time. A table still full after it exports the flows closest to their timeout early (evictBatch),
// so MaxFlows bounds memory without losing the traffic of new flows.
func (tab *FlowTable) full(when DateTimeNanoseconds) bool {
	if tab.MaxFlows <= 0 || len(tab.flows) < tab.MaxFlows {
		return false
	}
	if when-tab.lastFull >= SecondsInNanoseconds {
		tab.lastFull = when
		tab.Expire(when)
	}
	if len(tab.flows) >= tab.MaxFlows {
		tab.evictBatch(when)
	}
	return len(tab.flows) >= tab.MaxFlows
}

// evictBatch exports a tenth of MaxFlows (at least one), the flows whose next timer is nearest:
// those idle longest or closest to their active timeout. They end with lack of resources (RFC
// 5102), as a full table would also end them in an exporter. A tenth keeps the sort that picks them
// rare: the next one is due only after that many new flows.
func (tab *FlowTable) evictBatch(when DateTimeNanoseconds) {
	n := tab.MaxFlows / 10
	if n < 1 {
		n = 1
	}
	victims := make([]Flow, 0, len(tab.flows))
	for _, f := range tab.flowlist {
		if f != nil && f.Active() {
			victims = append(victims, f)
		}
	}
	sort.Slice(victims, func(i, j int) bool { return victims[i].nextEvent() < victims[j].nextEvent() })
	if n > len(victims) {
		n = len(victims)
	}
	tab.expiring = true
	for _, f := range victims[:n] {
		f.ExportWithoutContext(FlowEndReasonLackOfResources, when, when)
	}
	tab.expiring = false
	atomic.AddUint64(&tab.Stats.Evicted, uint64(n))
	if tab.SortOutput == SortTypeExpiryTime {
		tab.flushAllExports()
	} else if tab.SortOutput != SortTypeNone {
		tab.flushExports()
	}
}

// EvictedFlows returns how many flows were exported early because the table was at MaxFlows. Safe
// to call concurrently with Event.
func (tab *FlowTable) EvictedFlows() uint64 {
	return atomic.LoadUint64(&tab.Stats.Evicted)
}

// DroppedFlows returns how many new flows were refused because the table was at MaxFlows. Safe to
// call concurrently with Event.
func (tab *FlowTable) DroppedFlows() uint64 {
	return atomic.LoadUint64(&tab.Stats.Dropped)
}

func (tab *FlowTable) flushExports() {
	for i, exports := range tab.exports {
		var head, tail *exportRecord
		elem := exports.prev
		nr := 0
		for elem != exports {
			next := elem.prev
			if elem.exported() {
				if head == nil {
					head = elem
					head.next = nil
				} else {
					tail.next = elem
					elem.prev = nil
				}
				nr++
				tail = elem
			} else {
				break
			}
			elem = next
		}
		if head != nil {
			head.prev = tail
			tail.next = nil
			exports.prev = elem
			elem.next = exports
			tab.records.list[i].export.export(head, int(tab.id))
		}
	}
}

func (tab *FlowTable) flushAllExports() {
	for i, exports := range tab.exports {
		var head, tail *exportRecord
		elem := exports.prev
		nr := 0
		for elem != exports {
			next := elem.prev
			if elem.exported() {
				elem.unlink()
				if head == nil {
					head = elem
					head.next = nil
				} else {
					tail.next = elem
					elem.prev = nil
				}
				tail = elem
				nr++
			}
			elem = next
		}
		if head != nil {
			head.prev = tail
			tail.next = nil
			tab.records.list[i].export.export(head, int(tab.id))
		}
	}
}

func (tab *FlowTable) remove(entry Flow) {
	if tab.eof {
		return
	}
	// Only free the slot this flow holds. A key that is gone reads as slot 0, and freeing that
	// would hand another flow's slot to the next new flow: both keys then point at it, and the
	// older flow's packets are counted under the newer flow.
	old, ok := tab.flows[entry.Key()]
	if !ok || tab.flowlist[old] == nil || tab.flowlist[old].ID() != entry.ID() {
		return
	}
	tab.flowlist[old] = nil
	tab.freelist = append(tab.freelist, old)
	delete(tab.flows, entry.Key())
}

// EOF needs to be called upon end of file (e.g., program termination). All outstanding timers get expired, and the rest of the flows terminated with an eof event.
func (tab *FlowTable) EOF(now DateTimeNanoseconds) {
	tab.expiring = true
	tab.eof = true
	context := &EventContext{when: now}
	for _, v := range tab.flowlist {
		if v == nil {
			continue
		}
		context.initFlow(v)
		if now > v.nextEvent() {
			v.expire(context)
		}
		if v.Active() {
			v.EOF(context)
		}
	}
	tab.flows = make(map[string]int)
	tab.flowlist = nil
	tab.freelist = nil
	tab.expiring = false
	tab.eof = false

	if tab.SortOutput != SortTypeNone {
		tab.flushAllExports()
	}
}

// expireWindow expires all flows in the table due to end of the window. All outstanding timers get expired, and the rest of the flows terminated with a flowReaonEnd event.
func (tab *FlowTable) expireWindow() {
	tab.eof = true
	tab.expiring = true
	context := tab.context
	now := tab.context.when
	for _, v := range tab.flowlist {
		if v == nil {
			continue
		}
		if now > v.nextEvent() {
			v.expire(context)
		}
		if v.Active() {
			v.Export(FlowEndReasonEnd, context, now)
		}
	}
	for k := range tab.flows {
		delete(tab.flows, k)
	}
	for i := range tab.flowlist {
		tab.flowlist[i] = nil
	}
	tab.flowlist = tab.flowlist[:0]
	tab.freelist = tab.freelist[:0]
	tab.eof = false
	tab.expiring = false
	if tab.SortOutput == SortTypeExpiryTime {
		tab.flushAllExports()
	} else if tab.SortOutput != SortTypeNone {
		tab.flushExports()
	}
}

// FiveTuple returns true if the key function is the fivetuple key
func (tab *FlowTable) FiveTuple() bool {
	return tab.fivetuple
}

// ID returns the table id
func (tab *FlowTable) ID() uint8 {
	return tab.id
}
