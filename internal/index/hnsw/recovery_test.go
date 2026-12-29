package hnsw

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/storage/keys"
)

func TestSmallVaultCompactsAfterPinnedWrites(t *testing.T) {
	db := memPebble(t)
	defer db.Close()
	reg := NewRegistry(db)
	defer reg.Close()
	ws := [8]byte{13}
	c := makeCorpus("uniform", 16, 50, 23)
	insert := func(id [16]byte, v []float32) {
		t.Helper()
		if err := reg.Insert(t.Context(), ws, id, v); err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range c.ids {
		insert(id, c.vecs[i])
	}
	idx := reg.get(ws)
	q := make([]float32, c.dim)
	q[0] = 1
	pinned := idx.pin()
	insert(c.ids[0], q)
	err := idx.DeleteVector(c.ids[1])
	pinned.release()
	if err != nil {
		t.Fatal(err)
	}
	before := reg.ResidentBytes()
	for i := range 2000 {
		id := [16]byte{255}
		binary.BigEndian.PutUint32(id[12:], uint32(i))
		insert(id, q)
		if err := idx.DeleteVector(id); err != nil {
			t.Fatal(err)
		}
	}
	reg.WaitRepairs()
	if idx.delta.size > 2 || reg.ResidentBytes() > before {
		t.Errorf("after churn: %d changes, %d bytes (was %d)", idx.delta.size, reg.ResidentBytes(), before)
	}
	idx.deleted.Range(func(k, v any) bool { t.Errorf("retained deleted ID %x", k); return false })
	if err := reg.RebuildVault(ws); err != nil {
		t.Fatal(err)
	}
	reg.WaitRepairs()
	checkFlat(t, idx, 49)
	got, err := reg.Search(t.Context(), ws, q, 50)
	if err != nil || len(got) != 49 || got[0].ID != c.ids[0] || got[0].Score != 1 {
		t.Fatalf("updated ranking %v: %v", got, err)
	}
}

func checkFlat(t *testing.T, idx *Index, n int) {
	t.Helper()
	g := idx.base.Load()
	if idx.Len() != n || len(g.ids) != n || len(g.levels) != 0 || idx.delta.size != 0 {
		t.Fatalf("live=%d base=%d levels=%d changes=%d", idx.Len(), len(g.ids), len(g.levels), idx.delta.size)
	}
}

func TestShrinkReclaimsGraph(t *testing.T) {
	db := memPebble(t)
	defer db.Close()
	ws := [8]byte{12}
	c := makeCorpus("uniform", 16, 1050, 123)
	idx := persistCorpus(t, c, db, ws, false)
	defer idx.Close()
	idx.forceGraph = false
	for _, id := range c.ids[500:] {
		if err := idx.DeleteVector(id); err != nil {
			t.Fatal(err)
		}
	}
	idx.waitRepair()
	checkFlat(t, idx, 500)
}

func TestNonFiniteVectors(t *testing.T) {
	db := memPebble(t)
	defer db.Close()
	reg := NewRegistry(db)
	defer reg.Close()
	ws := [8]byte{22}
	q := []float32{1, 0}
	if err := reg.Insert(t.Context(), ws, [16]byte{9}, q); err != nil {
		t.Fatal(err)
	}
	for i, x := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		id := [16]byte{byte(i)}
		v := []float32{float32(x), 1}
		if err := reg.get(ws).Insert(id, v); err == nil {
			t.Errorf("direct insert accepted %v", x)
		}
		if err := reg.Insert(t.Context(), ws, id, v); err == nil {
			t.Errorf("insert accepted %v", x)
		}
		if _, err := Build(t.Context(), VectorSnapshot{Vectors: map[[16]byte][]float32{id: v}}, Params{}); err == nil {
			t.Errorf("build accepted %v", x)
		}
		if _, err := reg.Search(t.Context(), ws, v, 1); err == nil {
			t.Errorf("search accepted %v", x)
		}
		if _, _, _, err := reg.SearchLive(t.Context(), ws, v, 1, nil, 0); err == nil {
			t.Errorf("live search accepted %v", x)
		}
		if err := db.Set(keys.HNSWNodeKey(ws, id, 0xff), encodeVector(v), pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	idx := graphIndex(db, ws)
	defer idx.Close()
	if err := idx.LoadFromPebble(); err != nil {
		t.Fatal(err)
	}
	got, err := idx.Search(t.Context(), q, 4)
	if err != nil || len(got) != 4 || got[0].Score != 1 || got[0].ID != ([16]byte{9}) {
		t.Fatalf("ranking %v: %v", got, err)
	}
	for _, v := range got[1:] {
		if v.Score != 0 {
			t.Errorf("corrupt score %v", v)
		}
	}
}

func TestDiskCountsAndRecovery(t *testing.T) {
	db := memPebble(t)
	defer db.Close()
	ws := [8]byte{18}
	c := makeCorpus("uniform", 16, 120, 23)
	orig := persistCorpus(t, c, db, ws, false)
	orig.Close()
	reg := graphRegistry(db)
	defer reg.Close()
	reg.SetMaxBytes(1)
	check := func(n int) {
		t.Helper()
		count := reg.VaultVectors(ws)
		s := reg.RebuildStatus(ws)
		if count != n || reg.TotalVectors() != n || reg.VaultVectorBytes(ws) != int64(n*c.dim*4) || s == nil || s.Vectors != n {
			t.Errorf("want %d, got %d vectors, %d bytes, status %+v", n, count, reg.VaultVectorBytes(ws), s)
		}
	}
	check(120)
	idx := reg.get(ws)
	reg.TombstoneNode(ws, c.ids[1])
	reg.TombstoneNode(ws, c.ids[1])
	check(119)
	for _, id := range [][16]byte{c.ids[2], c.ids[2], {99}, {99}} {
		if err := reg.Insert(t.Context(), ws, id, c.vecs[3]); err != nil {
			t.Fatal(err)
		}
	}
	check(120)
	for range 2 {
		if err := idx.DeleteVector(c.ids[4]); err != nil {
			t.Fatal(err)
		}
	}
	check(119)
	reg.SetMaxBytes(4 << 20)
	if err := reg.RebuildVault(ws); err != nil {
		t.Fatal(err)
	}
	reg.WaitRepairs()
	check(119)
	got, _, stats, err := reg.SearchLive(t.Context(), ws, c.vecs[1], 10, nil, 0)
	if s := reg.RebuildStatus(ws); err != nil || s == nil || s.State != "done" || stats.ExactScan || idx.diskOnly || len(got) != 10 || got[0].ID == c.ids[1] {
		t.Fatalf("status %+v stats %+v hits %v error %v", s, stats, got, err)
	}
}

func TestInsertDuringTightRebuild(t *testing.T) {
	ws := [8]byte{23}
	reg, db, c, gate := repairAt(t, "built", ws)
	defer reg.Close()
	idx := reg.get(ws)
	other := NewRegistryWithBudget(db, 0, 0, reg.budget)
	defer other.Close()
	ws2 := [8]byte{24}
	if err := other.Insert(t.Context(), ws2, c.ids[0], c.vecs[0]); err != nil {
		close(gate.release)
		t.Fatal(err)
	}
	reg.SetMaxBytes(reg.ResidentBytes())
	id := [16]byte{255, 255}
	q := make([]float32, c.dim)
	q[0] = 1
	err := reg.Insert(t.Context(), ws, id, q)
	err2 := other.Insert(t.Context(), ws2, id, q)
	close(gate.release)
	if err2 != nil {
		t.Fatal(err2)
	}
	other.WaitRepairs()
	if other.get(ws2).diskOnly || other.VaultVectors(ws2) != 2 {
		t.Fatalf("shared budget recovery failed: %+v", other.RebuildStatus(ws2))
	}
	if err != nil {
		t.Fatal(err)
	}
	reg.WaitRepairs()
	got, err := reg.Search(t.Context(), ws, q, 1)
	if idx.diskOnly || idx.Len() != len(c.ids)+1 || err != nil || len(got) != 1 || got[0].ID != id {
		t.Fatalf("disk=%v count=%d hits=%v error=%v", idx.diskOnly, idx.Len(), got, err)
	}
}

func TestPersistedGraphLoadBudget(t *testing.T) {
	db := memPebble(t)
	defer db.Close()
	ws := [8]byte{25}
	c := makeCorpus("uniform", 384, 2000, 23)
	orig := persistCorpus(t, c, db, ws, false)
	orig.Close()
	for _, ef := range []int{0, EfConstruction} {
		reg := NewRegistryWithEfConstruction(db, ef)
		reg.SetMaxBytes(12 << 20)
		n := reg.VaultVectors(ws)
		reg.WaitRepairs()
		if s := reg.RebuildStatus(ws); n != 2000 || s != nil || reg.ResidentBytes() > 12<<20 || len(reg.get(ws).base.Load().levels) != 2000 {
			t.Errorf("ef=%d n=%d status=%+v bytes=%d", ef, n, s, reg.ResidentBytes())
		}
		reg.Close()
	}
}

func TestChangedNeighborsAreNotRetired(t *testing.T) {
	c := makeCorpus("uniform", 16, 2000, 44)
	idx := buildCorpus(t, c, nil, [8]byte{31}, nil)
	defer idx.Close()
	q := make([]float32, c.dim)
	q[0] = 1
	neighbors, err := idx.Search(t.Context(), q, 60)
	if err != nil || len(neighbors) != 60 {
		t.Fatalf("neighbors=%d: %v", len(neighbors), err)
	}
	for _, h := range neighbors {
		idx.Insert(h.ID, q)
	}
	got, _, stats, err := idx.SearchLive(t.Context(), q, 10, nil, 0)
	if err != nil || len(got) != 10 || stats.RetiredExpanded != 0 || stats.ExactScan {
		t.Fatalf("hits=%d stats=%+v: %v", len(got), stats, err)
	}
	for _, h := range got {
		if h.Score != 1 {
			t.Errorf("stale score %v", h)
		}
	}
}

func TestLoadCleansLegacyLayers(t *testing.T) {
	db := memPebble(t)
	defer db.Close()
	ws := [8]byte{29}
	idx := graphIndex(db, ws)
	defer idx.Close()
	for i := range 400 {
		id := [16]byte{1, byte(i >> 8), byte(i)}
		if err := idx.StoreVector(id, []float32{1, float32(i)}); err != nil {
			t.Fatal(err)
		}
		for l := range 3 {
			if err := db.Set(keys.HNSWNodeKey(ws, id, byte(l)), []byte{0, 0}, pebble.NoSync); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := idx.LoadFromPebble(); err != nil {
		t.Fatal(err)
	}
	for k := range graphKeys(t, db, ws) {
		if len(k) == 26 {
			t.Fatalf("obsolete layer %x", k)
		}
	}
	re := graphIndex(db, ws)
	defer re.Close()
	if err := re.LoadFromPebble(); err != nil || re.Len() != 400 || re.RebuildStatus() != nil {
		t.Fatalf("lost vectors or generation: n=%d status=%v err=%v", re.Len(), re.RebuildStatus(), err)
	}
}

func TestDotRejectsShortSlice(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("dot read past slice length")
		}
	}()
	dot(make([]float32, 8), make([]float32, 7, 8))
}
