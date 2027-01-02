package sim

func cycleEnabled(name string) bool {
	for _, scenario := range cycleScenarios {
		if name == scenario {
			return true
		}
	}
	return false
}

func cycleScenario(s *simulation) {
	s.elect(1)
	name := s.result.Scenario
	leader := uint64(1)
	invoke := func(op Operation) {
		op.Node = leader
		if op.Actor == "" {
			op.Actor = "owner"
		}
		s.invokeOperation(op, 1000)
	}
	call := func(op Operation) Operation {
		s.phase(op.Kind, leader, func() { invoke(op) })
		return s.lastOperation()
	}
	first := Operation{Kind: "produce", Producer: "sensor", Sequence: 1, Payload: "sensor"}
	check := first
	check.Kind = "receipt"
	checkpoint := Operation{Kind: "checkpoint", Group: "readers", Offset: 1}
	cursor := Operation{Kind: "read-checkpoint", Group: "readers"}
	policy := Operation{Kind: "retention", Count: 1}
	page := Operation{Kind: "fetch", Offset: 1, Count: 8, Bytes: 1024}
	s.requireOffset(call(first), 1)
	batch := func(ops ...Operation) {
		start := len(s.result.History)
		for _, op := range ops {
			s.schedule(s.now+1, Trace{Kind: "concurrent-" + op.Kind, Node: leader}, func() { invoke(op) })
		}
		s.settle()
		for _, out := range s.result.History[start:] {
			s.require(out, success)
		}
	}
	switch name {
	case "snapshot-catchup", "read-during-install":
		s.powerOff(3)
		s.requireOffset(call(policy), 1)
		for i := range 12 {
			s.requireOffset(s.append(1, "next"), uint64(i+2))
		}
		s.restart(3)
		if name == "read-during-install" {
			batch(check, Operation{Kind: "fetch", Offset: 13, Count: 1, Bytes: 128})
		}
		s.heartbeat(1, 6)
		s.expect(s.nodes[3] != nil && s.nodes[3].Status().SnapshotIndex >= 16, "INV-23", "missing snapshot")
		s.requireReplicated(13)
		s.powerOff(1)
		s.elect(3)
		leader = 3
		s.requireOffset(call(check), 1)
		s.require(call(page), rejected)
	case "compaction-under-load":
		policy.Count = 3
		s.requireOffset(call(policy), 1)
		for range 4 {
			batch(Operation{Kind: "append", Payload: "alpha"}, Operation{Kind: "append", Payload: "beta"}, check, cursor)
		}
		s.requireReplicated(9)
		s.expect(s.nodes[1].Status().SnapshotIndex >= 12, "INV-22", "no compaction")
		s.require(call(page), rejected)
	case "receipt-after-restart", "conflicting-after-expiry", "retained-leader-loss", "checkpoint-gap":
		s.requireOffset(call(checkpoint), 1)
		s.requireOffset(call(policy), 1)
		s.requireOffset(s.append(1, "next"), 2)
		s.powerOff(1)
		if name == "retained-leader-loss" {
			s.elect(2)
			leader = 2
		} else {
			s.restart(1)
			s.elect(1)
		}
		s.requireOffset(call(check), 1)
		switch name {
		case "conflicting-after-expiry":
			first.Payload = "different"
			s.require(call(first), rejected)
		case "checkpoint-gap":
			s.requireOffset(s.append(1, "third"), 3)
			page.Offset = 2
			s.require(call(page), rejected)
			s.requireOffset(call(cursor), 1)
		default:
			s.requireOffset(call(first), 1)
		}
	case "superseded-after-restart":
		next := first
		next.Sequence++
		s.requireOffset(call(next), 2)
		s.powerOff(1)
		s.restart(1)
		s.elect(1)
		s.require(call(check), rejected)
	case "empty-window", "byte-only", "count-only", "restore-disabled":
		switch name {
		case "empty-window":
			policy.Count = 0
			policy.Bytes = 1
		case "byte-only":
			policy.Count = 0
			policy.Bytes = 6
		}
		s.require(call(policy), success)
		if name == "empty-window" {
			page.Offset = 2
			s.require(call(page), success)
			s.requireOffset(call(check), 1)
			s.requireOffset(s.append(1, "immediately expired"), 2)
			return
		}
		s.requireOffset(s.append(1, "b"), 2)
		if name == "restore-disabled" {
			policy.Count = 0
			s.requireOffset(call(policy), 2)
			s.requireOffset(s.append(1, "c"), 3)
		}
		s.require(call(page), rejected)
		page.Offset = 2
		s.require(call(page), success)
	case "actor-isolation":
		check.Actor = "other"
		s.require(call(check), rejected)
		first.Actor = "other"
		s.requireOffset(call(first), 2)
	case "sequence-hole":
		first.Sequence = 3
		s.require(call(first), rejected)
		s.requireOffset(call(check), 1)
	case "concurrent-receipts":
		batch(first, first, check, checkpoint, cursor, page, check, first)
		s.requireReplicated(1)
	case "checkpoint-regression":
		s.requireOffset(s.append(1, "b"), 2)
		checkpoint.Offset = 2
		s.requireOffset(call(checkpoint), 2)
		checkpoint.Offset = 1
		s.require(call(checkpoint), rejected)
		s.requireOffset(call(cursor), 2)
	default:
		s.fail("INV-09", "unknown scenario")
	}
}
