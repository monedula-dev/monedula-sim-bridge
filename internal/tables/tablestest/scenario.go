package tablestest

// Standard builds the scenario every check replays: one table per writer
// and per delete kind, sent as a host would.
//
//   - lkc-sim.orders (Tableflow, v2, unpartitioned, cflt_metadata_* columns,
//     the PORTABLE naming Confluent Cloud Console picks by default): two
//     appends, then a position delta (a position delete file and an upsert
//     row).
//   - iceberg.events (Kafka Connect sink, v2, day(ts)): an append over two
//     days, then an upsert (an equality delete file on id and the new row).
//   - redpanda.orders (Redpanda, v2, hour("redpanda.timestamp"), flattened
//     redpanda.* columns): three appends, then the oldest snapshot expires.
//   - audit (the table client, no dot: namespace default, v3,
//     bucket[4](user)): an append, then two deletion vectors on one file,
//     the second replacing the first.
//   - aiven.clicks (Aiven, v2): one append (a test drops it).
func Standard() *Host {
	h := NewHost(1)

	o := h.CreateTable("lkc-sim.orders", "tableflow", 2, []Field{
		{1, "key", "string", true}, {2, "amount", "long", false}, {3, "cflt_metadata_topic", "string", true},
		{4, "cflt_metadata_partition", "int", true}, {5, "cflt_metadata_offset", "long", true}, {6, "ts", "timestamp", false},
	}, nil, 0)
	c := o.Begin("append", 1200)
	f1 := c.Append(
		Row{1: "k1", 2: int64(100), 3: "orders", 4: int64(0), 5: int64(0), 6: int64(1000)},
		Row{1: "k2", 2: int64(200), 3: "orders", 4: int64(0), 5: int64(1), 6: int64(1100)},
		Row{1: "k3", 2: nil, 3: "orders", 4: int64(1), 5: int64(0), 6: nil},
	)
	c.Commit()
	c = o.Begin("append", 2400)
	c.Append(
		Row{1: "k4", 2: int64(400), 3: "orders", 4: int64(1), 5: int64(1), 6: int64(2300)},
		Row{1: "k5", 2: int64(500), 3: "orders", 4: int64(0), 5: int64(2), 6: int64(2350)},
	)
	c.Commit()
	c = o.Begin("overwrite", 3600)
	c.DeletePositions(f1[0], 1)
	c.Append(Row{1: "k2", 2: int64(222), 3: "orders", 4: int64(0), 5: int64(3), 6: int64(3500)})
	c.Commit()

	e := h.CreateTable("iceberg.events", "connectSink", 2, []Field{
		{1, "id", "long", true}, {2, "name", "string", false}, {3, "ts", "timestamp", false}, {4, "score", "double", false},
	}, []PartField{{3, 1000, "day", "ts_day"}}, 0)
	c = e.Begin("append", 1200)
	c.Append(
		Row{1: int64(1), 2: "a", 3: int64(1000), 4: 1.5},
		Row{1: int64(2), 2: "b", 3: int64(2000), 4: -0.25},
		Row{1: int64(3), 2: "c", 3: int64(86400000 + 3600000), 4: nil},
		Row{1: int64(4), 2: nil, 3: nil, 4: 3.0},
	)
	c.Commit()
	c = e.Begin("overwrite", 2400)
	c.DeleteEquality([]int{1}, map[string]any{"ts_day": int64(0)}, []any{int64(1)})
	c.Append(Row{1: int64(1), 2: "a2", 3: int64(2200), 4: 9.0})
	c.Commit()

	r := h.CreateTable("redpanda.orders", "redpandaIceberg", 2, []Field{
		{1, "redpanda.partition", "int", true}, {2, "redpanda.offset", "long", true},
		{3, "redpanda.timestamp", "timestamp", true}, {4, "value", "string", false},
	}, []PartField{{3, 1000, "hour", "redpanda.timestamp_hour"}}, 0)
	for i := int64(0); i < 3; i++ {
		c = r.Begin("append", 1200*(i+1))
		c.Append(
			Row{1: int64(0), 2: 2 * i, 3: 1000 * (i + 1), 4: "v" + string(rune('a'+i))},
			Row{1: int64(1), 2: 2*i + 1, 3: 1000*(i+1) + 10, 4: nil},
		)
		c.Commit()
	}
	r.Expire(4000)

	a := h.CreateTable("audit", "", 3, []Field{
		{1, "id", "long", true}, {2, "user", "string", true}, {3, "level", "string", false},
	}, []PartField{{2, 1000, "bucket[4]", "user_bucket"}}, 0)
	c = a.Begin("append", 1200)
	af := c.Append(
		Row{1: int64(1), 2: "alice", 3: "info"},
		Row{1: int64(2), 2: "alice", 3: "warn"},
		Row{1: int64(3), 2: "alice", 3: nil},
		Row{1: int64(4), 2: "bob", 3: "info"},
	)
	c.Commit()
	c = a.Begin("delete", 2400)
	c.DeletePositions(af[0], 0)
	c.Commit()
	c = a.Begin("delete", 3600)
	c.DeletePositions(af[0], 2)
	c.Commit()

	k := h.CreateTable("aiven.clicks", "aivenIceberg", 2, []Field{{1, "id", "long", true}}, nil, 0)
	c = k.Begin("append", 1200)
	c.Append(Row{1: int64(7)}, Row{1: int64(8)})
	c.Commit()

	h.Catalog()
	return h
}
